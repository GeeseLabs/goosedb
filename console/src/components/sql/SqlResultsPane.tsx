import { ChevronDown, Cpu, Download, Play } from "lucide-react";
import mascotStandby from "../../assets/mascot-builder-standby.webp";
import { fmtBytes, fmtMs, fmtNum, SQL_SNIPPETS, statePillTone, type SqlSnippet } from "../../lib/format";
import { summarizeExecutionTelemetry } from "../../lib/telemetry";
import type { JobRecord, ResultViewQuery, SandboxPosture } from "../../types";
import { ColumnStatsPanel } from "../ColumnStatsPanel";
import { HighlightedPlan, PlansTabs, ProfileDag, RboTraceView } from "../ProfileDag";
import { ResultGrid } from "../ResultGrid";
import type { FailedStatementInfo, SqlDockTab, SucceededStatementResult } from "./types";

interface SqlResultsPaneProps {
  dockTab: SqlDockTab;
  onDockTabChange: (tab: SqlDockTab) => void;
  activeJob: JobRecord | null;
  displayJob: JobRecord | null;
  running: boolean;
  elapsedMs: number;
  runError: string | null;
  inlineIssueVisible: boolean;
  failedStatement: FailedStatementInfo | null;
  lastSucceeded: SucceededStatementResult | null;
  activeTabTitle?: string;
  ranAtMs: number | null;
  resultStale: boolean;
  activeResultView: ResultViewQuery | null;
  onResultViewChange: (view: ResultViewQuery | null) => void;
  exportOpen: boolean;
  onToggleExport: () => void;
  onCloseExport: () => void;
  onExport: (format: "csv" | "tsv" | "jsonl" | "json") => void;
  onJumpToLine: (line: number) => void;
  onRunAllStatements: () => void;
  onApplyQuickTemplate: (snippet: SqlSnippet, runImmediately: boolean) => void;
  sandbox?: SandboxPosture | null;
  modKey: string;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

const QUICK_START_IDS = ["explain-q6", "tables", "sample-query"];

export function SqlResultsPane({
  dockTab,
  onDockTabChange,
  activeJob,
  displayJob,
  running,
  elapsedMs,
  runError,
  inlineIssueVisible,
  failedStatement,
  lastSucceeded,
  activeTabTitle,
  ranAtMs,
  resultStale,
  activeResultView,
  onResultViewChange,
  exportOpen,
  onToggleExport,
  onCloseExport,
  onExport,
  onJumpToLine,
  onRunAllStatements,
  onApplyQuickTemplate,
  sandbox,
  modKey,
  onToast,
}: SqlResultsPaneProps) {
  const prog = activeJob?.progress;
  const splitPct =
    prog && prog.splits_total > 0
      ? Math.min(100, Math.round((prog.splits_done / prog.splits_total) * 100))
      : null;

  const inspectJob = activeJob ?? displayJob;
  const hasVisibleResult = Boolean(displayJob && !displayJob.explain_text && !running && dockTab === "results");
  const isProfileGroup = dockTab === "profile" || dockTab === "plans" || dockTab === "rbo";

  const hasActiveResultView = Boolean(
    activeResultView &&
      (activeResultView.sort || (activeResultView.filters && activeResultView.filters.length > 0)),
  );

  const quickTemplates = SQL_SNIPPETS.filter((s) => QUICK_START_IDS.includes(s.id));
  const telemetry = summarizeExecutionTelemetry(inspectJob, sandbox);

  const dockTabsLeft = (
    <div className="flex h-full items-center gap-1" role="tablist" aria-label="SQL output views">
      <button
        role="tab"
        aria-selected={dockTab === "results"}
        className={`tab-btn ${dockTab === "results" ? "active" : ""}`}
        onClick={() => onDockTabChange("results")}
      >
        Results
      </button>
      <button
        role="tab"
        aria-selected={dockTab === "stats"}
        className={`tab-btn ${dockTab === "stats" ? "active" : ""}`}
        disabled={!displayJob || Boolean(displayJob.explain_text)}
        onClick={() => onDockTabChange("stats")}
      >
        Column Stats
      </button>
      <button
        role="tab"
        aria-selected={isProfileGroup}
        className={`tab-btn ${isProfileGroup ? "active" : ""}`}
        disabled={!inspectJob}
        onClick={() => onDockTabChange("profile")}
      >
        Profile
      </button>
    </div>
  );

  const exportControl = displayJob && !displayJob.explain_text && (
    <div className="flex items-center gap-1">
      {telemetry && (
        <button
          id="btn-inspect-plan-spill"
          className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
          title="Inspect physical execution plan, operator timings, and memory/spill diagnostics"
          onClick={() => onDockTabChange("profile")}
        >
          <Cpu size={11} />
          <span className="mono">{fmtMs(telemetry.wallMs)}</span>
          {telemetry.isSpilled ? (
            <span className="pill warn !py-0 !text-[10px]">
              Spill {telemetry.spilledBytes > 0 ? fmtBytes(telemetry.spilledBytes) : "active"}
            </span>
          ) : (
            <span className="hidden sm:inline" style={{ color: "var(--ink-3)" }}>
              · In-Memory
            </span>
          )}
        </button>
      )}
      <button
        id="export-csv"
        className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
        title={
          hasActiveResultView
            ? "Export active sorted/filtered full result as CSV"
            : "Export full result as CSV"
        }
        onClick={() => onExport("csv")}
      >
        <Download size={11} />
        {hasActiveResultView ? "Export view CSV" : "Export CSV"}
      </button>
      <div className="relative">
        <button
          className="soft-btn soft-btn-outlined !h-6 !px-1.5 !text-[11px]"
          onClick={(e) => {
            e.stopPropagation();
            onToggleExport();
          }}
        >
          <span className="sr-only">Other export formats</span>
          <ChevronDown size={11} />
        </button>
        {exportOpen && (
          <div
            className="nb-modal absolute top-[calc(100%+4px)] right-0 z-30 flex w-[160px] flex-col gap-0.5 p-1"
            onClick={(e) => e.stopPropagation()}
          >
            <button
              id="export-jsonl"
              className="soft-btn justify-start !h-7 !text-[11.5px]"
              onClick={() => {
                onCloseExport();
                onExport("jsonl");
              }}
            >
              <Download size={11} />
              Download JSONL
            </button>
            <button
              className="soft-btn justify-start !h-7 !text-[11.5px]"
              onClick={() => {
                onCloseExport();
                onExport("tsv");
              }}
            >
              <Download size={11} />
              Download TSV
            </button>
            <button
              className="soft-btn justify-start !h-7 !text-[11.5px]"
              onClick={() => {
                onCloseExport();
                onExport("json");
              }}
            >
              <Download size={11} />
              Download JSON
            </button>
          </div>
        )}
      </div>
    </div>
  );

  return (
    <div className="nb-card min-h-0 flex-1">
      {running && (
        <div className="studio-laser-seam" aria-hidden="true">
          <div
            className={`studio-laser-bar ${splitPct == null ? "indeterminate" : ""}`}
            style={splitPct != null ? { width: `${Math.max(8, splitPct)}%` } : undefined}
          />
        </div>
      )}
      {!hasVisibleResult && (
        <div
          className="flex h-[38px] shrink-0 items-center justify-between gap-3 px-3.5"
          style={{ background: "var(--surface-subtle)", borderBottom: "1px solid var(--border-soft)" }}
        >
          {dockTabsLeft}
          <div className="flex items-center gap-1.5">
            {isProfileGroup && inspectJob && (
              <div className="nb-seg mr-1" role="group" aria-label="Profile subviews">
                <button
                  className={dockTab === "profile" ? "active" : ""}
                  onClick={() => onDockTabChange("profile")}
                >
                  DAG
                </button>
                <button
                  className={dockTab === "plans" ? "active" : ""}
                  onClick={() => onDockTabChange("plans")}
                >
                  Plans
                </button>
                {(inspectJob.rbo_trace?.length ?? 0) > 0 && (
                  <button
                    className={dockTab === "rbo" ? "active" : ""}
                    onClick={() => onDockTabChange("rbo")}
                  >
                    RBO ({inspectJob.rbo_trace!.length})
                  </button>
                )}
              </div>
            )}
            {running ? (
              <span className="pill info">
                {activeJob?.progress?.phase || activeJob?.state || "RUNNING"} · {(elapsedMs / 1000).toFixed(1)}s
                {activeJob?.progress?.bytes_scanned ? ` · ${fmtBytes(activeJob.progress.bytes_scanned)}` : ""}
              </span>
            ) : activeJob ? (
              <>
                {activeJob.state.toUpperCase() !== "SUCCEEDED" && (
                  <span className={`pill ${statePillTone(activeJob.state)}`}>{activeJob.state}</span>
                )}
                {exportControl}
              </>
            ) : null}
          </div>
        </div>
      )}

      <div className="min-h-0 flex-1 overflow-auto">
        {dockTab === "results" && (
          <div className="flex h-full flex-col">
            {running && (() => {
              const phaseLabel = (prog?.phase || activeJob?.state || "RUNNING").toUpperCase();
              const spillActive = Boolean(prog && prog.spilled_bytes > 0);
              const basePct = splitPct ?? Math.min(92, Math.round(18 + ((elapsedMs / 18) % 74)));
              const tracks = [
                { id: "TRK-01 · SCAN", pct: Math.min(100, basePct + 8), warn: false },
                { id: "TRK-02 · PRUNE", pct: Math.min(100, basePct), warn: false },
                {
                  id: spillActive ? "TRK-03 · SPILL" : "TRK-03 · EXEC",
                  pct: Math.max(10, basePct - 8),
                  warn: spillActive,
                },
                { id: "TRK-04 · MERGE", pct: Math.max(6, basePct - 18), warn: false },
              ];
              return (
                <>
                  <div className="studio-daw-load" role="status" aria-live="polite">
                    <div className="studio-daw-head">
                      <div className="flex flex-wrap items-center gap-2.5">
                        <span className="studio-led hot" />
                        <span className="font-bold" style={{ color: "var(--accent)" }}>
                          {phaseLabel}
                        </span>
                        <span style={{ color: "var(--ink)" }}>{(elapsedMs / 1000).toFixed(2)}s</span>
                        {prog && prog.total_stages > 0 && (
                          <span style={{ color: "var(--ink-3)" }}>
                            STAGE {prog.current_stage}/{prog.total_stages}
                          </span>
                        )}
                        {prog && prog.active_workers > 0 && (
                          <span style={{ color: "var(--ink-3)" }}>{prog.active_workers}W</span>
                        )}
                      </div>
                      <div className="flex flex-wrap items-center gap-2.5 text-[11px]" style={{ color: "var(--ink-2)" }}>
                        {prog && prog.bytes_scanned > 0 && (
                          <span>
                            SCAN {fmtBytes(prog.bytes_scanned)}
                            {prog.estimated_scan_bytes > 0 ? ` / ~${fmtBytes(prog.estimated_scan_bytes)}` : ""}
                          </span>
                        )}
                        {prog && prog.rows_scanned > 0 && <span>{fmtNum(prog.rows_scanned)} ROWS</span>}
                        {spillActive && (
                          <span className="pill warn !py-0 !text-[10.5px]">
                            SPILL {fmtBytes(prog!.spilled_bytes)}
                          </span>
                        )}
                        {splitPct != null && (
                          <span>
                            {prog?.splits_done}/{prog?.splits_total} ({splitPct}%)
                          </span>
                        )}
                      </div>
                    </div>

                    <div className="studio-daw-tracks">
                      <div className="studio-playhead" aria-hidden="true" />
                      {tracks.map((trk) => {
                        const lit = Math.round((trk.pct / 100) * 20);
                        return (
                          <div key={trk.id} className="studio-daw-row">
                            <span>{trk.id}</span>
                            <div className="studio-daw-vu" aria-hidden="true">
                              {Array.from({ length: 20 }, (_, i) => (
                                <span
                                  key={i}
                                  className={`studio-daw-seg ${
                                    i < lit
                                      ? trk.warn && i >= 12
                                        ? "warn"
                                        : i >= 17
                                          ? "hot"
                                          : "on"
                                      : ""
                                  }`}
                                />
                              ))}
                            </div>
                            <span className="text-right" style={{ color: "var(--ink-3)" }}>
                              {trk.pct}%
                            </span>
                          </div>
                        );
                      })}
                    </div>
                  </div>

                  <div className="studio-skel-list" aria-hidden="true">
                    {[0, 1, 2].map((r) => (
                      <div key={r} className="studio-skel-row">
                        <div className="studio-skel-bar" style={{ width: `${72 - r * 10}%` }} />
                        <div className="studio-skel-bar" style={{ width: `${56 + r * 8}%` }} />
                        <div className="studio-skel-bar" style={{ width: `${64 - r * 6}%` }} />
                      </div>
                    ))}
                  </div>
                </>
              );
            })()}

            {failedStatement && displayJob && !running && (
              <div className="statement-fail-banner" role="alert">
                <span className="statement-fail-title">
                  {failedStatement.total > 1
                    ? `Statement ${failedStatement.index} of ${failedStatement.total} failed`
                    : "Statement failed"}
                  {inlineIssueVisible ? "" : ":"}
                </span>
                {!inlineIssueVisible && <span className="statement-fail-msg">{failedStatement.message}</span>}
                {lastSucceeded && lastSucceeded.statementTotal > 1 && (
                  <>
                    <span className="statement-fail-sep" aria-hidden="true">
                      ·
                    </span>
                    <span className="statement-fail-note">
                      Showing Statement {lastSucceeded.statementIndex} result below
                    </span>
                  </>
                )}
                {failedStatement.line != null && (
                  <>
                    <span className="statement-fail-sep" aria-hidden="true">
                      ·
                    </span>
                    <button className="statement-fail-jump" onClick={() => onJumpToLine(failedStatement.line!)}>
                      Jump to line {failedStatement.line}
                    </button>
                  </>
                )}
              </div>
            )}

            {activeJob?.sink_summary && (
              <div
                className="mx-3 mt-3 flex flex-wrap items-center gap-3 rounded px-3.5 py-2 text-[12px]"
                style={{ background: "var(--ok-soft)", color: "var(--ok-text)" }}
              >
                <strong>Sink Committed</strong>
                {activeJob.sink_summary.location && (
                  <span className="mono">{activeJob.sink_summary.location}</span>
                )}
                {activeJob.sink_summary.rows_written != null && (
                  <span className="mono">{fmtNum(activeJob.sink_summary.rows_written)} rows</span>
                )}
                {activeJob.sink_summary.bytes_written != null && (
                  <span className="mono">{fmtBytes(activeJob.sink_summary.bytes_written)}</span>
                )}
              </div>
            )}

            {activeJob?.explain_text ? (
              <div className="p-3.5">
                <HighlightedPlan text={activeJob.explain_text} />
              </div>
            ) : displayJob && !running ? (
              <ResultGrid
                key={displayJob.job_id}
                job={displayJob}
                runTitle={
                  lastSucceeded && lastSucceeded.statementTotal > 1
                    ? `${activeTabTitle ?? "Query"} · Statement ${lastSucceeded.statementIndex}`
                    : activeTabTitle
                }
                ranAtMs={lastSucceeded?.ranAtMs ?? ranAtMs}
                stale={resultStale}
                headerLeft={dockTabsLeft}
                headerRight={exportControl}
                onViewChange={onResultViewChange}
                toast={onToast}
              />
            ) : failedStatement && !running ? (
              <div className="statement-fail-card" role="alert">
                <div className="statement-fail-card-title">
                  {failedStatement.total > 1
                    ? `Statement ${failedStatement.index} of ${failedStatement.total} failed`
                    : "Statement failed"}
                </div>
                <div className="statement-fail-card-msg">
                  {inlineIssueVisible
                    ? "Error details are highlighted inline in the SQL editor above."
                    : failedStatement.message}
                </div>
                <div className="flex items-center gap-2 pt-1">
                  {failedStatement.line != null && (
                    <button
                      className="soft-btn soft-btn-outlined !h-7 !text-[12px]"
                      onClick={() => onJumpToLine(failedStatement.line!)}
                    >
                      Jump to line {failedStatement.line}
                    </button>
                  )}
                  {failedStatement.total > 1 && (
                    <button
                      className="soft-btn soft-btn-outlined !h-7 !text-[12px]"
                      onClick={onRunAllStatements}
                    >
                      Run all statements
                    </button>
                  )}
                </div>
              </div>
            ) : !runError && !running ? (
              <div className="flex flex-1 flex-col items-center justify-center gap-3 p-8 text-center">
                <img
                  src={mascotStandby}
                  alt="GooseDB Chief Systems Goose"
                  className="studio-standby-mascot"
                />
                <div className="text-[13.5px] font-bold tracking-tight" style={{ color: "var(--ink)" }}>
                  Ready to run SQL
                </div>
                <div className="text-[12px]" style={{ color: "var(--ink-3)" }}>
                  Press <span className="pill">{modKey} + Enter</span> to run the active statement or selection, or{" "}
                  <span className="pill">Shift + {modKey} + Enter</span> to run all statements.
                </div>
                <div className="mt-1 flex flex-wrap items-center justify-center gap-2">
                  {quickTemplates.map((tpl) => (
                    <button
                      key={tpl.id}
                      data-template={tpl.isTemplate ? "true" : undefined}
                      className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[11.5px]"
                      title={tpl.description}
                      onClick={() => onApplyQuickTemplate(tpl, true)}
                    >
                      <Play size={10} fill="currentColor" />
                      {tpl.label}
                    </button>
                  ))}
                </div>
              </div>
            ) : null}
          </div>
        )}

        {dockTab === "stats" && displayJob && !displayJob.explain_text && (
          <ColumnStatsPanel
            jobId={displayJob.job_id}
            schema={displayJob.schema}
            rows={[]}
            offset={0}
            totalRows={displayJob.total_rows}
            filters={activeResultView?.filters}
            variant="full"
          />
        )}

        {dockTab === "profile" && (
          <ProfileDag
            profile={inspectJob?.profile}
            job={inspectJob}
            sandbox={sandbox}
            running={running}
          />
        )}
        {dockTab === "rbo" && <RboTraceView trace={inspectJob?.rbo_trace} />}
        {dockTab === "plans" && (
          <PlansTabs
            logical={inspectJob?.logical_plan}
            optimized={inspectJob?.optimized_plan}
            physical={inspectJob?.physical_plan}
          />
        )}
      </div>
    </div>
  );
}
