import { formatJobOrigin, jobHistory } from "../lib/jobHistory";
import { Download, Layers, Square } from "lucide-react";
import { type ReactNode, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api } from "../api";
import {
  fragmentAttempts,
  FragmentAttemptsTable,
  HighlightedSql,
  PlansTabs,
  ProfileDag,
  RboTraceView,
} from "../components/ProfileDag";
import { downloadBlob, fmtBytes, fmtMs, fmtNum, formatCell, statePillTone } from "../lib/format";
import { formatErrorGuidance } from "../lib/posture";
import { fromJobRecord, serializeToProfileV1Ndjson } from "../lib/profile";
import type { JobRecord, ResultChunkResponse, SandboxPosture } from "../types";

interface JobsPageProps {
  jobs: JobRecord[];
  totalCount: number;
  nextCursor?: string | null;
  loadingMore?: boolean;
  onLoadMore?: () => void;
  sandbox?: SandboxPosture | null;
  selectedJobId: string | null;
  onSelectJob: (jobId: string) => void;
  authEpoch: number;
  refreshControl: ReactNode;
  onReload: () => void;
  onOpenJobInStudio: (job: JobRecord) => void;
  onOpenJobInPlayer?: (job: JobRecord) => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

const JOB_STATES = ["ALL", "RUNNING", "QUEUED", "SUCCEEDED", "FAILED", "CANCELLED"] as const;

export function JobsPage({
  jobs,
  totalCount,
  nextCursor,
  loadingMore = false,
  onLoadMore,
  sandbox = null,
  selectedJobId,
  onSelectJob,
  authEpoch,
  refreshControl,
  onReload,
  onOpenJobInStudio,
  onOpenJobInPlayer,
  onToast,
}: JobsPageProps) {
  const [stateFilter, setStateFilter] = useState<(typeof JOB_STATES)[number]>("ALL");
  const [search, setSearch] = useState("");
  const [tab, setTab] = useState<"lineage" | "results" | "profile" | "rbo" | "plans">(() => {
    try {
      const t = new URLSearchParams(window.location.search).get("tab");
      if (t === "lineage" || t === "results" || t === "profile" || t === "rbo" || t === "plans") return t;
    } catch {
      // Ignore.
    }
    return "lineage";
  });

  const [previewChunkIdx, setPreviewChunkIdx] = useState(0);
  const [previewData, setPreviewData] = useState<ResultChunkResponse | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewError, setPreviewError] = useState<string | null>(null);

  const { filtered, activeJob } = useMemo(
    () => jobHistory(jobs, stateFilter, search, selectedJobId),
    [jobs, stateFilter, search, selectedJobId],
  );

  const previewRequest = useRef<AbortController | null>(null);
  const fetchPreview = useCallback(async (job: JobRecord, chunk: number) => {
    previewRequest.current?.abort();
    previewRequest.current = new AbortController();
    const { signal } = previewRequest.current;
    setPreviewLoading(true);
    setPreviewError(null);
    try {
      const res = await api.jobResultChunk(job.job_id, chunk, 50, signal);
      if (!signal?.aborted) {
        setPreviewChunkIdx(chunk);
        setPreviewData(res);
      }
    } catch (err) {
      if (!signal?.aborted) {
        setPreviewData(null);
        setPreviewError(err instanceof Error ? err.message : "Failed to fetch result chunk.");
      }
    } finally {
      if (!signal?.aborted) setPreviewLoading(false);
    }
  }, []);

  // Reset preview & abort in-flight preview fetches when switching jobs or auth epoch.
  useEffect(() => {
    setPreviewData(null);
    setPreviewError(null);
    setPreviewChunkIdx(0);
    if (!activeJob || tab !== "results" || activeJob.state.toUpperCase() !== "SUCCEEDED") return;
    void fetchPreview(activeJob, 0);
    return () => previewRequest.current?.abort();
  }, [activeJob?.job_id, activeJob?.state, tab, authEpoch, fetchPreview]);

  async function handleCancel(jobId: string) {
    try {
      await api.cancelJob(jobId);
      onToast(`Cancelled job #${jobId}`, "warn");
      onReload();
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Cancel failed", "err");
    }
  }

  async function handleExport(jobId: string, format: "csv" | "tsv" | "jsonl") {
    try {
      const blob = await api.exportJobResults(jobId, format);
      downloadBlob(blob, `goose-job-${jobId}.${format}`);
      onToast(`Exported job #${jobId} as ${format.toUpperCase()}`);
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Export failed", "err");
    }
  }

  return (
    <section id="page-jobs" className="nb-page-scroll">
      <div id="panel-jobs" className="nb-page-inner">
        <div className="ops-heading">
          <div>
            <h2>Query history</h2>
            <p>Select a query to inspect its SQL, results or failure details.</p>
          </div>
          {refreshControl}
        </div>
        <div className="nb-card">
          <div className="nb-card-head flex-wrap">
            <div className="flex flex-wrap items-center gap-2">
              <input
                type="search"
                className="nb-input"
                aria-label="Search loaded jobs"
                placeholder="Search SQL, job ID, origin, or model"
                value={search}
                onChange={(e) => setSearch(e.target.value)}
              />
              <select
                className="nb-select"
                aria-label="Job status"
                value={stateFilter}
                onChange={(e) => setStateFilter(e.target.value as typeof stateFilter)}
              >
                {JOB_STATES.map((st) => (
                  <option key={st} value={st}>
                    {st === "ALL" ? "All statuses" : st[0] + st.slice(1).toLowerCase()}
                  </option>
                ))}
              </select>
              {(search || stateFilter !== "ALL") && (
                <button
                  className="soft-btn"
                  onClick={() => {
                    setSearch("");
                    setStateFilter("ALL");
                  }}
                >
                  Clear
                </button>
              )}
            </div>
            <span className="ops-note" aria-live="polite">
              {fmtNum(filtered.length)} of {fmtNum(jobs.length)} loaded
            </span>
          </div>
          <div className="nb-scroll-body max-h-[300px]">
            <table className="goose-table job-list">
              <thead>
                <tr>
                  <th>Query</th>
                  <th>Origin</th>
                  <th>Status</th>
                  <th>Submitted</th>
                  <th className="num">Duration</th>
                  <th className="num">Rows</th>
                  <th className="text-right">Action</th>
                </tr>
              </thead>
              <tbody>
                {filtered.length === 0 ? (
                  <tr>
                    <td colSpan={7} className="py-8 text-center" style={{ color: "var(--ink-3)" }}>
                      {jobs.length
                        ? "No loaded jobs match these filters."
                        : "No jobs yet. Run a query in SQL to see it here."}
                    </td>
                  </tr>
                ) : (
                  filtered.map((j) => {
                    const active = ["QUEUED", "RUNNING"].includes(j.state.toUpperCase());
                    const origin = formatJobOrigin(j);
                    return (
                      <tr
                        key={j.job_id}
                        className={`cursor-pointer ${activeJob?.job_id === j.job_id ? "selected" : ""}`}
                        onClick={() => onSelectJob(j.job_id)}
                      >
                        <td className="job-query">
                          <button
                            className="block w-full text-left"
                            aria-pressed={activeJob?.job_id === j.job_id}
                            title={j.sql}
                            onClick={(e) => {
                              e.stopPropagation();
                              onSelectJob(j.job_id);
                            }}
                          >
                            <span className="mono block truncate">{j.sql}</span>
                            <span className="ops-note block truncate">{j.job_id}</span>
                          </button>
                        </td>
                        <td className="whitespace-nowrap">
                          <div className="flex flex-col items-start gap-0.5">
                            <span
                              className={`pill ${origin.tone}`}
                              data-write-origin={origin.label}
                              title={j.idempotency_key ? `idempotency_key: ${j.idempotency_key}` : undefined}
                            >
                              {origin.label}
                            </span>
                            {origin.modelHint && (
                              <span
                                className="mono max-w-[160px] truncate text-[10.5px]"
                                style={{ color: "var(--ink-3)" }}
                                title={j.idempotency_key ?? origin.modelHint}
                              >
                                {origin.modelHint}
                              </span>
                            )}
                          </div>
                        </td>
                        <td>
                          <span className={`pill ${statePillTone(j.state)}`}>{j.state}</span>
                        </td>
                        <td className="whitespace-nowrap">
                          {j.submitted_at_ms != null ? new Date(j.submitted_at_ms).toLocaleString() : "—"}
                        </td>
                        <td className="mono num">{fmtMs(j.wall_ms)}</td>
                        <td className="mono num">{fmtNum(j.total_rows)}</td>
                        <td className="text-right">
                          {active && (
                            <button
                              className="nb-btn nb-btn-sm nb-btn-danger"
                              onClick={(e) => {
                                e.stopPropagation();
                                void handleCancel(j.job_id);
                              }}
                            >
                              <Square size={10} fill="currentColor" />
                              Cancel
                            </button>
                          )}
                        </td>
                      </tr>
                    );
                  })
                )}
              </tbody>
            </table>
          </div>
          {nextCursor && onLoadMore && (
            <div
              className="flex items-center justify-between px-3.5 py-2 text-[11.5px]"
              style={{
                borderTop: "1px solid var(--border-faint)",
                background: "var(--surface-subtle)",
                color: "var(--ink-3)",
              }}
            >
              <span className="mono">
                Showing {fmtNum(jobs.length)} of {fmtNum(totalCount)} jobs
              </span>
              <button
                className="soft-btn soft-btn-outlined !h-6 !px-2.5 !text-[11px]"
                disabled={loadingMore}
                onClick={onLoadMore}
              >
                {loadingMore ? "Loading..." : "Load older jobs"}
              </button>
            </div>
          )}
        </div>

        {/* Job Inspector */}
        {activeJob && (() => {
          const activeOrigin = formatJobOrigin(activeJob);
          return (
          <div className="nb-card">
            <div className="nb-card-head flex-wrap">
              <div className="flex flex-wrap items-center gap-2.5">
                <span className="mono break-all text-[13px] font-bold">Job #{activeJob.job_id}</span>
                <span className={`pill ${statePillTone(activeJob.state)}`}>{activeJob.state}</span>
                <span className={`pill ${activeOrigin.tone}`} data-write-origin={activeOrigin.label}>
                  {activeOrigin.label}
                </span>
                {activeOrigin.modelHint && (
                  <span className="pill info" title={activeJob.idempotency_key ?? undefined}>
                    model:{activeOrigin.modelHint}
                  </span>
                )}
                {activeJob.routing_mode && <span className="pill accent">{activeJob.routing_mode}</span>}
                {activeJob.stage_execution_mode && (
                  <span className="pill info">stage:{String(activeJob.stage_execution_mode)}</span>
                )}
                {activeJob.progress?.distributed_execution_id != null && (
                  <span className="mono text-[11px]" style={{ color: "var(--ink-3)" }}>
                    exec_id={activeJob.progress.distributed_execution_id}
                  </span>
                )}
              </div>
              <button className="nb-btn nb-btn-sm" onClick={() => onOpenJobInStudio(activeJob)}>
                Open in SQL
              </button>
            </div>

            <div
              className="flex items-center px-3"
              style={{ borderBottom: "1px solid var(--border-soft)", background: "var(--bg)" }}
            >
              <div className="flex flex-wrap items-center gap-1">
                <button
                  className={`tab-btn ${tab === "lineage" ? "active" : ""}`}
                  onClick={() => setTab("lineage")}
                >
                  Overview
                </button>
                <button
                  className={`tab-btn ${tab === "results" ? "active" : ""}`}
                  onClick={() => setTab("results")}
                >
                  Results
                </button>
                <button
                  className={`tab-btn ${tab === "profile" ? "active" : ""}`}
                  onClick={() => setTab("profile")}
                >
                  Profile
                </button>
                <button className={`tab-btn ${tab === "rbo" ? "active" : ""}`} onClick={() => setTab("rbo")}>
                  Optimizer trace
                </button>
                <button className={`tab-btn ${tab === "plans" ? "active" : ""}`} onClick={() => setTab("plans")}>
                  Plans
                </button>
              </div>
            </div>

            <div className="p-4">
              {tab === "lineage" && (
                <div className="flex flex-col gap-4">
                  {activeJob.error && (
                    <div className="flex flex-col gap-1.5">
                      <div
                        className="mono rounded px-3.5 py-2.5 text-[12px]"
                        style={{
                          background: "var(--err-soft)",
                          color: "var(--err-text)",
                          border: "1px solid var(--err)",
                        }}
                      >
                        {activeJob.error}
                      </div>
                      {formatErrorGuidance(activeJob.error_code, sandbox) && (
                        <div className="query-error-hint rounded">
                          {formatErrorGuidance(activeJob.error_code, sandbox)}
                        </div>
                      )}
                    </div>
                  )}

                  <HighlightedSql sql={activeJob.sql} />
                  <div className="ops-facts">
                    <span>
                      Origin <b>{activeOrigin.label}</b>
                    </span>
                    {activeOrigin.modelHint && (
                      <span>
                        Model <b className="mono">{activeOrigin.modelHint}</b>
                      </span>
                    )}
                    {activeJob.idempotency_key && (
                      <span>
                        Idempotency key <b className="mono">{activeJob.idempotency_key}</b>
                      </span>
                    )}
                    {activeJob.submitted_at_ms != null && (
                      <span>
                        Submitted <b>{new Date(activeJob.submitted_at_ms).toLocaleString()}</b>
                      </span>
                    )}
                    <span>
                      Duration <b>{fmtMs(activeJob.wall_ms)}</b>
                    </span>
                    <span>
                      Rows <b>{fmtNum(activeJob.total_rows)}</b>
                    </span>
                    <span>
                      Scanned <b>{fmtBytes(activeJob.bytes_scanned)}</b>
                    </span>
                    {activeJob.progress?.charged_scan_bytes != null && (
                      <span>
                        Charged <b>{fmtBytes(activeJob.progress.charged_scan_bytes)}</b>
                      </span>
                    )}
                    <span>
                      Spilled <b>{fmtBytes(activeJob.progress?.spilled_bytes ?? 0)}</b>
                    </span>
                  </div>

                  <details
                    key={activeJob.job_id}
                    open={activeJob.state.toUpperCase() === "FAILED" && fragmentAttempts(activeJob).length > 0}
                  >
                    <summary className="mb-2 cursor-pointer text-[12.5px] font-bold">
                      Fragment attempts and lineage
                    </summary>
                    <FragmentAttemptsTable job={activeJob} framed />
                  </details>
                </div>
              )}

              {tab === "results" && activeJob.state.toUpperCase() !== "SUCCEEDED" && (
                <p className="ops-note">
                  Results are available after a query succeeds. See Overview for this job’s status.
                </p>
              )}
              {tab === "results" && activeJob.state.toUpperCase() === "SUCCEEDED" && (
                <div className="flex flex-col gap-3">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="mono text-[12px]" style={{ color: "var(--ink-3)" }}>
                      {previewData
                        ? `Chunk ${previewData.chunk_index + 1} / ${Math.max(1, previewData.chunk_count)} · Showing ${fmtNum(previewData.rows.length)} preview rows (max 50/chunk)`
                        : previewLoading
                          ? "Loading result chunk..."
                          : "Result preview"}
                    </span>
                    <div className="flex items-center gap-1.5">
                      {activeJob.state.toUpperCase() === "SUCCEEDED" && !activeJob.explain_text && (
                        <>
                          <button
                            className="soft-btn soft-btn-outlined !h-7 !text-[11px]"
                            onClick={() => void handleExport(activeJob.job_id, "csv")}
                          >
                            <Download size={11} />
                            CSV
                          </button>
                          <button
                            className="soft-btn soft-btn-outlined !h-7 !text-[11px]"
                            onClick={() => void handleExport(activeJob.job_id, "tsv")}
                          >
                            <Download size={11} />
                            TSV
                          </button>
                          <button
                            className="soft-btn soft-btn-outlined !h-7 !text-[11px]"
                            onClick={() => void handleExport(activeJob.job_id, "jsonl")}
                          >
                            <Download size={11} />
                            JSONL
                          </button>
                        </>
                      )}
                      <button
                        data-job-prev
                        className="soft-btn soft-btn-outlined !h-7 !text-[11.5px]"
                        disabled={previewLoading || previewChunkIdx <= 0}
                        onClick={() => void fetchPreview(activeJob, previewChunkIdx - 1)}
                      >
                        ‹ Previous chunk
                      </button>
                      <button
                        data-job-next
                        className="soft-btn soft-btn-outlined !h-7 !text-[11.5px]"
                        disabled={previewLoading || !previewData || previewChunkIdx + 1 >= previewData.chunk_count}
                        onClick={() => void fetchPreview(activeJob, previewChunkIdx + 1)}
                      >
                        Next chunk ›
                      </button>
                    </div>
                  </div>

                  {previewError && (
                    <div
                      className="rounded px-3 py-2 text-[12px]"
                      style={{ background: "var(--err-soft)", color: "var(--err-text)" }}
                    >
                      {previewError}
                    </div>
                  )}

                  {previewData && (
                    <div className="overflow-x-auto rounded" style={{ border: "1px solid var(--border-soft)" }}>
                      <table className="goose-table">
                        <thead>
                          <tr>
                            {activeJob.schema.map((c, idx) => (
                              <th key={idx}>{c.name}</th>
                            ))}
                          </tr>
                        </thead>
                        <tbody>
                          {previewData.rows.length === 0 ? (
                            <tr>
                              <td
                                colSpan={Math.max(1, activeJob.schema.length)}
                                className="py-5 text-center"
                                style={{ color: "var(--ink-3)" }}
                              >
                                0 rows in this chunk.
                              </td>
                            </tr>
                          ) : (
                            previewData.rows.map((r, rIdx) => (
                              <tr key={rIdx}>
                                {r.map((cell, cIdx) => {
                                  const f = formatCell(cell, activeJob.schema[cIdx]?.data_type);
                                  return (
                                    <td key={cIdx} className={`mono ${f.kind === "num" ? "num" : ""}`}>
                                      {f.kind === "null" ? <span className="italic opacity-60">NULL</span> : f.text}
                                    </td>
                                  );
                                })}
                              </tr>
                            ))
                          )}
                        </tbody>
                      </table>
                    </div>
                  )}
                </div>
              )}

              {tab === "profile" && (
                <div className="flex flex-col gap-2">
                  <div className="flex flex-wrap items-center justify-end gap-1.5">
                    {onOpenJobInPlayer && (
                      <button
                        type="button"
                        className="soft-btn soft-btn-outlined !h-7 !text-[11.5px]"
                        onClick={() => onOpenJobInPlayer(activeJob)}
                      >
                        <Layers size={11} />
                        Open in Profile Player
                      </button>
                    )}
                    <button
                      type="button"
                      className="soft-btn soft-btn-outlined !h-7 !text-[11.5px]"
                      onClick={() => {
                        void (async () => {
                          try {
                            const ndjson = await api.jobProfile(activeJob.job_id, false);
                            downloadBlob(
                              new Blob([ndjson], { type: "application/x-ndjson" }),
                              `${activeJob.job_id}.gprof.jsonl`,
                            );
                          } catch {
                            const fallback = serializeToProfileV1Ndjson(fromJobRecord(activeJob, false));
                            downloadBlob(
                              new Blob([fallback], { type: "application/x-ndjson" }),
                              `${activeJob.job_id}.gprof.jsonl`,
                            );
                          }
                          onToast(`Downloaded ${activeJob.job_id}.gprof.jsonl`, "ok");
                        })();
                      }}
                    >
                      <Download size={11} />
                      Download .gprof.jsonl
                    </button>
                  </div>
                  <div
                    className="h-[520px] overflow-hidden rounded"
                    style={{ border: "1px solid var(--border-soft)" }}
                  >
                    <ProfileDag profile={activeJob.profile} job={activeJob} />
                  </div>
                </div>
              )}
              {tab === "rbo" && <RboTraceView trace={activeJob.rbo_trace} />}
              {tab === "plans" && (
                <PlansTabs
                  logical={activeJob.logical_plan}
                  optimized={activeJob.optimized_plan}
                  physical={activeJob.physical_plan}
                />
              )}
            </div>
          </div>
          );
        })()}
      </div>
    </section>
  );
}
