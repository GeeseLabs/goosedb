import { Copy, RefreshCw, Terminal } from "lucide-react";
import { type ReactNode, useState } from "react";
import { api, type CoordinatorStatus } from "../api";
import { CacheSummaryCard } from "../components/cluster/CacheSummaryCard";
import {
  computeCacheHitPct,
  PerWorkerTimeSeriesChart,
  type TimeRangeKey,
  type WorkerSamplePoint,
} from "../components/Charts";
import { AdminRequiredCard } from "../components/PageChrome";
import { WorkerSlotsDrawer } from "../components/WorkerSlotsDrawer";
import { fmtBytes, fmtMs, fmtNum, fmtPct, statePillTone } from "../lib/format";
import { canReloadCluster, getConsoleCapabilities } from "../lib/posture";
import { getRuntimeOrigin } from "../lib/sql";
import type { ClusterResponse, WorkerEntry } from "../types";

interface ClusterPageProps {
  cluster: ClusterResponse | null;
  workerHistory: WorkerSamplePoint[];
  coordinatorStatus: CoordinatorStatus;
  timeRange: TimeRangeKey;
  onTimeRangeChange: (next: TimeRangeKey) => void;
  refreshControl: ReactNode;
  adminForbidden: boolean;
  authEpoch: number;
  onReload: () => void;
  onNavigateSql: () => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

export function pythonConnectSnippet(origin: string, authRequired: boolean): string {
  const token = authRequired ? ', token=os.environ["GOOSE_TOKEN"]' : "";
  return `import pygoose${authRequired ? ", os" : ""}
con = pygoose.connect("${origin}"${token})
df = con.sql("SELECT COUNT(*) AS lineitems FROM sample.tpch.lineitem").to_polars()`;
}

export function ClusterPage({
  cluster,
  workerHistory,
  coordinatorStatus,
  timeRange,
  onTimeRangeChange,
  refreshControl,
  adminForbidden,
  authEpoch,
  onReload,
  onNavigateSql,
  onToast,
}: ClusterPageProps) {
  const [inspectWorker, setInspectWorker] = useState<WorkerEntry | null>(null);
  const [reloading, setReloading] = useState(false);
  const [reloadRestartFields, setReloadRestartFields] = useState<string[]>([]);
  const [reloadWarnings, setReloadWarnings] = useState<string[]>([]);
  const [qcTab, setQcTab] = useState<"cli" | "python" | "http" | "worker">("cli");

  if (adminForbidden) {
    return (
      <AdminRequiredCard
        pageId="page-cluster"
        detail={
          <>
            Cluster metrics require <code>cluster:admin</code>. You can continue running queries in SQL and
            inspecting your jobs.
          </>
        }
        action={
          <button className="nb-btn nb-btn-run" onClick={onNavigateSql}>
            <Terminal size={13} />
            Open SQL
          </button>
        }
      />
    );
  }

  const sb = cluster?.sandbox ?? null;
  const { canMutate, canDrainWorkers, jobStoreTierLabel } = getConsoleCapabilities(sb);
  const canReload = canReloadCluster(sb, adminForbidden);
  const workers = cluster?.workers ?? [];
  const metrics = cluster?.metrics;
  const healthy: WorkerEntry[] = [];
  const attention: WorkerEntry[] = [];
  for (const worker of workers) {
    const ready = /^(healthy|ready)$/i.test(worker.state);
    (ready ? healthy : attention).push(worker);
  }
  const orderedWorkers = [...attention, ...healthy];
  const offline = attention.filter((w) => w.state.toLowerCase() === "offline").length;
  const totalCap = healthy.reduce((acc, w) => acc + w.slot_capacity, 0);
  const totalTasks = healthy.reduce((acc, w) => acc + w.active_tasks, 0);
  const slotPct = totalCap > 0 ? Math.min(100, (totalTasks / totalCap) * 100) : 0;

  const origin = getRuntimeOrigin();
  const authRequired = Boolean(sb?.auth_required);
  const connectSnippets: Record<typeof qcTab, string> = {
    cli: authRequired
      ? `goose sql --connect ${origin} --token "$GOOSE_TOKEN" -c "SELECT COUNT(*) AS lineitems FROM sample.tpch.lineitem"`
      : `goose sql --connect ${origin} -c "SELECT COUNT(*) AS lineitems FROM sample.tpch.lineitem"`,
    python: pythonConnectSnippet(origin, authRequired),
    http: authRequired
      ? `curl -X POST ${origin}/api/v1/query -H "Authorization: Bearer $GOOSE_TOKEN" -H 'Content-Type: application/json' -d "{\\"sql\\":\\"SELECT COUNT(*) AS lineitems FROM sample.tpch.lineitem\\"}"`
      : `curl -X POST ${origin}/api/v1/query -H 'Content-Type: application/json' -d "{\\"sql\\":\\"SELECT COUNT(*) AS lineitems FROM sample.tpch.lineitem\\"}"`,
    worker: `goose worker --join ${origin} --cluster-token-file /etc/goose/cluster.token`,
  };

  async function handleDrain(worker: WorkerEntry) {
    if (!canDrainWorkers) return;
    try {
      await api.drainWorker(worker);
      onToast(`Drain requested for ${worker.worker_id}`, "warn");
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Drain failed", "err");
    } finally {
      onReload();
    }
  }

  async function handleClusterReload() {
    if (!canReload || reloading) return;
    setReloading(true);
    try {
      const res = await api.reloadCluster();
      const restartFields = res.restart_required_fields ?? [];
      const warnings = res.warnings ?? [];
      setReloadRestartFields(restartFields);
      setReloadWarnings(warnings);
      onToast(
        restartFields.length > 0
          ? `Cluster reloaded (${fmtNum(res.mounts)} mounts); restart required for: ${restartFields.join(", ")}`
          : `Cluster reloaded (${fmtNum(res.mounts)} mounts)`,
        restartFields.length > 0 || warnings.length > 0 ? "warn" : "ok",
      );
      onReload();
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Cluster reload failed", "warn");
    } finally {
      setReloading(false);
    }
  }

  return (
    <section id="page-cluster" className="nb-page-scroll">
      <div className="nb-page-inner">
        <div className="ops-heading">
          <div>
            <h2>Cluster overview</h2>
            <p>
              Coordinator <span className={`pill ${statePillTone(coordinatorStatus)}`}>{coordinatorStatus}</span>
              {cluster && (
                <>
                  {" "}
                  · {cluster.mode} · {canMutate ? "Writable" : "Read-only"}
                </>
              )}
            </p>
          </div>
          {refreshControl}
        </div>

        {!cluster ? (
          <div className="nb-card p-5">Cluster data unavailable. Refresh to try again.</div>
        ) : (
          <>
            {workers.length === 0 ? (
              <div id="local-engine-status-card" className="nb-card">
                <div className="nb-card-head">
                  <h3>{cluster.local_engine ? "Local engine" : "No workers connected"}</h3>
                  <button className="nb-btn nb-btn-sm" onClick={onNavigateSql}>
                    Open SQL
                  </button>
                </div>
                <div className="p-4">
                  <p className="ops-note">
                    {cluster.local_engine
                      ? "Queries can run on this machine. No remote workers are connected."
                      : "Check worker registration or use Quick connect below to join a worker."}
                  </p>
                  <div className="ops-facts mt-3">
                    {cluster.local_engine && (
                      <span>
                        Threads <b>{fmtNum(cluster.local_engine.threads)}</b>
                      </span>
                    )}
                    {sb?.memory_limit_bytes != null && (
                      <span>
                        Memory limit <b>{fmtBytes(sb.memory_limit_bytes)}</b>
                      </span>
                    )}
                    {metrics && (
                      <span>
                        Queued queries <b>{fmtNum(metrics.queued_queries)}</b>
                      </span>
                    )}
                  </div>
                </div>
              </div>
            ) : (
              <>
                <div className="ops-summary">
                  <div>
                    <span>Healthy / registered workers</span>
                    <strong>
                      {healthy.length} / {workers.length}
                    </strong>
                    <span>{offline} offline</span>
                  </div>
                  <div>
                    <span>Tasks / slots on healthy workers</span>
                    <strong>
                      {totalTasks} / {totalCap}
                    </strong>
                    <div className="bar-track">
                      <div className="bar-seg" style={{ width: slotPct + "%", background: "var(--chart-1)" }} />
                    </div>
                  </div>
                  <div>
                    <span>Queued queries</span>
                    <strong>{metrics?.queued_queries ?? "—"}</strong>
                  </div>
                  <div>
                    <span>Running queries</span>
                    <strong>{metrics?.active_queries ?? "—"}</strong>
                  </div>
                </div>
                <div className="nb-card">
                  <div className="nb-card-head flex-wrap">
                    <h3>Workers</h3>
                    <span className="ops-note">
                      {attention.length ? `${attention.length} with other statuses shown first` : "All workers healthy"}
                    </span>
                  </div>
                  <div className="nb-scroll-body max-h-[360px]">
                    <table className="goose-table worker-list">
                      <thead>
                        <tr>
                          <th>Worker</th>
                          <th>State</th>
                          <th>RPC endpoint</th>
                          <th className="num">Cores</th>
                          <th>Active / Slots</th>
                          <th className="num">Memory</th>
                          <th className="num">Cache hit</th>
                          <th className="text-right">Actions</th>
                        </tr>
                      </thead>
                      <tbody>
                        {orderedWorkers.map((w) => {
                          const cap = Math.max(1, w.slot_capacity);
                          const pct = Math.min(100, (w.active_tasks / cap) * 100);
                          const hitPct = computeCacheHitPct(w.cache);
                          return (
                            <tr key={w.worker_id}>
                              <td className="mono whitespace-nowrap font-bold" style={{ color: "var(--ink)" }}>
                                {w.worker_id}
                              </td>
                              <td>
                                <span className={`pill ${statePillTone(w.state)}`}>{w.state}</span>
                              </td>
                              <td>
                                <div className="mono text-[11.5px]" style={{ color: "var(--ink)" }}>
                                  {w.rpc_addr}
                                </div>
                                <div className="mono text-[10.5px]" style={{ color: "var(--ink-muted)" }}>
                                  gen={w.generation} · inst={w.instance_id}
                                </div>
                              </td>
                              <td className="mono num">{w.cpu_cores}</td>
                              <td className="min-w-[130px]">
                                <div className="flex items-center gap-2">
                                  <div className="bar-track">
                                    <div
                                      className="bar-seg"
                                      style={{ width: `${pct}%`, background: "var(--chart-1)" }}
                                    />
                                  </div>
                                  <span className="mono text-[11.5px]">
                                    {w.active_tasks}/{w.slot_capacity}
                                  </span>
                                </div>
                              </td>
                              <td className="mono num">
                                {w.cache
                                  ? `${fmtBytes(w.cache.managed_memory_bytes)} / ${fmtBytes(w.cache.managed_memory_limit_bytes)}`
                                  : "—"}
                              </td>
                              <td className="mono num">{hitPct != null ? fmtPct(hitPct) : "—"}</td>
                              <td className="whitespace-nowrap text-right">
                                <button
                                  className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
                                  onClick={() => setInspectWorker(w)}
                                >
                                  Inspect
                                </button>
                                <button
                                  className="nb-btn nb-btn-sm nb-btn-danger ml-1.5"
                                  disabled={!canDrainWorkers || w.state.toUpperCase() === "DRAINING"}
                                  title={canDrainWorkers ? undefined : "Disabled in read-only mode"}
                                  onClick={() => void handleDrain(w)}
                                >
                                  Drain
                                </button>
                              </td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                </div>

                {/* Live Per-Worker Activity Chart */}
                <div className="nb-card">
                  <div className="nb-card-head flex-wrap">
                    <div className="min-w-0">
                      <div className="text-[13px] font-bold">Worker activity</div>
                      <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                        Active tasks, managed memory, and cache hit ratio over the selected window
                      </div>
                    </div>
                    <div className="flex items-center gap-2">
                      <span className="mono hidden text-[11px] sm:inline" style={{ color: "var(--ink-3)" }}>
                        {fmtNum(workerHistory.length)} {workerHistory.length === 1 ? "sample" : "samples"}
                      </span>
                      <div className="nb-seg" role="group" aria-label="Cluster time range">
                        {(["1m", "5m", "15m", "1h"] as const).map((k) => (
                          <button
                            key={k}
                            data-time-range={k}
                            className={timeRange === k ? "active" : ""}
                            onClick={() => onTimeRangeChange(k)}
                          >
                            {k}
                          </button>
                        ))}
                      </div>
                    </div>
                  </div>
                  <div className="p-4">
                    <PerWorkerTimeSeriesChart history={workerHistory} currentWorkers={workers} range={timeRange} />
                  </div>
                </div>
              </>
            )}
            <details id="cluster-posture-strip" className="nb-card ops-settings">
              <summary>Configuration and limits</summary>
              <div className="ops-facts">
                <span className={`pill ${canMutate ? "ok" : "warn"}`}>{canMutate ? "Writable" : "Read-Only"}</span>
                <span className="pill">Job Store: {jobStoreTierLabel}</span>
                {sb && <span className="pill">{sb.auth_required ? "Bearer auth" : "No token required"}</span>}
                {sb && <span className="pill">{sb.scratch_enabled ? "Scratch on" : "Scratch off"}</span>}
                {sb?.memory_limit_bytes != null && (
                  <span className="pill">Mem {fmtBytes(sb.memory_limit_bytes)}</span>
                )}
                {sb?.default_max_scan_bytes != null && (
                  <span className="pill">Max Scan {fmtBytes(sb.default_max_scan_bytes)}</span>
                )}
                {sb?.default_timeout_ms != null && (
                  <span className="pill">Timeout {fmtMs(sb.default_timeout_ms)}</span>
                )}
                {sb && (
                  <span className="pill">
                    Max Input {fmtNum(sb.max_input_rows)} rows / {fmtBytes(sb.max_input_bytes)}
                  </span>
                )}
                {sb && (
                  <span className="pill">{sb.local_path_confinement ? "Paths Confined" : "Local Paths Open"}</span>
                )}
              </div>
              {metrics && (
                <div className="ops-facts">
                  <span>
                    Healthy <b>{metrics.healthy_workers}</b>
                  </span>
                  <span>
                    Draining <b>{metrics.draining_workers}</b>
                  </span>
                  <span>
                    Idle <b>{metrics.idle_seconds}s</b>
                  </span>
                  <span>
                    Scale out <b>{fmtBytes(cluster.scale_out_threshold_bytes)}</b>
                  </span>
                  <span>
                    Cores <b>{metrics.total_cluster_cores}</b>
                  </span>
                </div>
              )}
              <div className="ops-facts">
                <button
                  id="btn-cluster-reload"
                  className="nb-btn nb-btn-sm"
                  disabled={!canReload || reloading}
                  title={
                    canReload
                      ? "Reload workspace mounts and auth configuration from disk (POST /api/v1/cluster/reload)"
                      : "Reload requires cluster:admin"
                  }
                  onClick={() => void handleClusterReload()}
                >
                  <RefreshCw size={12} className={reloading ? "animate-spin" : ""} />
                  Reload from Disk
                </button>
              </div>
              {reloadRestartFields.length > 0 && (
                <div
                  className="mt-2 rounded px-3 py-2 text-[11.5px]"
                  style={{ background: "var(--warn-soft)", color: "var(--warn-text)" }}
                >
                  Restart required for startup-only settings: {reloadRestartFields.join(", ")}
                </div>
              )}
              {reloadWarnings.length > 0 && (
                <div
                  className="mt-2 rounded px-3 py-2 text-[11.5px]"
                  style={{ background: "var(--warn-soft)", color: "var(--warn-text)" }}
                >
                  {reloadWarnings.join(" · ")}
                </div>
              )}
            </details>
          </>
        )}

        {/* Merged Object Cache Card */}
        <CacheSummaryCard cache={cluster?.cache ?? null} />

        {/* Compact Collapsible Quick Connect */}
        <details className="nb-card">
          <summary
            className="flex cursor-pointer items-center justify-between px-4 py-2.5 text-[12px] font-semibold"
            style={{ background: "var(--surface-subtle)", color: "var(--ink-2)" }}
          >
            <span>Quick connect ({origin})</span>
            <span className="mono text-[10.5px]" style={{ color: "var(--ink-3)" }}>
              CLI · Python · HTTP · Worker
            </span>
          </summary>
          <div className="flex flex-col gap-2.5 p-4">
            <div className="flex items-center justify-between gap-2">
              <div className="nb-seg">
                {(["cli", "python", "http", "worker"] as const).map((k) => (
                  <button key={k} className={qcTab === k ? "active" : ""} onClick={() => setQcTab(k)}>
                    {k.toUpperCase()}
                  </button>
                ))}
              </div>
              <button
                className="nb-btn nb-btn-sm shrink-0"
                onClick={() => {
                  navigator.clipboard?.writeText(connectSnippets[qcTab]).catch(() => {});
                  onToast(`Copied ${qcTab.toUpperCase()} connect snippet`);
                }}
              >
                <Copy size={12} />
                Copy
              </button>
            </div>
            <pre className="plan-pre !text-[11.5px]">{connectSnippets[qcTab]}</pre>
          </div>
        </details>
      </div>

      <WorkerSlotsDrawer worker={inspectWorker} authEpoch={authEpoch} onClose={() => setInspectWorker(null)} />
    </section>
  );
}
