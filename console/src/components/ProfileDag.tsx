import {
  Flame,
  GitBranch,
  Grid3x3,
  Layers,
  Maximize2,
  Scan,
  TableProperties,
  ZoomIn,
  ZoomOut,
} from "lucide-react";
import { useCallback, useMemo, useRef, useState } from "react";
import { fmtBytes, fmtMs, fmtNum, fmtPrunedFiles, tokenizePlan, tokenizeSql } from "../lib/format";
import { summarizeExecutionTelemetry } from "../lib/localFiles";
import { extractExchangeId, heatStrokeColor, summarizeShuffle } from "../lib/shuffleHeatmap";
import type { JobRecord, ProfileNodeDto, RboTraceDto, SandboxPosture } from "../types";
import { ShuffleHeatmap } from "./ShuffleHeatmap";

export function HighlightedSql({
  sql,
  wrap = true,
  className,
}: {
  sql: string;
  wrap?: boolean;
  className?: string;
}) {
  const spans = tokenizeSql(sql);
  return (
    <pre
      className={className ? `plan-pre ${className}` : "plan-pre"}
      style={wrap ? { whiteSpace: "pre-wrap", wordBreak: "break-word" } : undefined}
    >
      {spans.map((s, i) =>
        s.cls ? (
          <span key={i} className={s.cls}>
            {s.text}
          </span>
        ) : (
          <span key={i}>{s.text}</span>
        ),
      )}
    </pre>
  );
}

export function HighlightedPlan({ text }: { text: string }) {
  const spans = tokenizePlan(text);
  return (
    <pre className="plan-pre">
      {spans.map((s, i) =>
        s.cls ? (
          <span key={i} className={s.cls}>
            {s.text}
          </span>
        ) : (
          <span key={i}>{s.text}</span>
        ),
      )}
    </pre>
  );
}

/* ============================================================================
 * White-Box Execution Profile Tree Analysis & 2D DAG Layout
 * ============================================================================ */

interface EnrichedNode {
  id: number;
  node: ProfileNodeDto;
  depth: number;
  parentId: number | null;
  childrenIds: number[];
  wallMs: number;
  childWallMs: number;
  selfMs: number;
  totalSharePct: number;
  selfSharePct: number;
  category: "scan" | "join" | "agg" | "sort" | "filter" | "other";
  accent: string;
  badgeBg: string;
  badgeFg: string;
  isHotspot: boolean;
  // Layout coords (top-down DAG)
  x: number;
  y: number;
}

const NODE_W = 248;
const NODE_H = 104;
const GAP_X = 34;
const GAP_Y = 58;

function classifyOperator(op: string): {
  category: EnrichedNode["category"];
  accent: string;
  badgeBg: string;
  badgeFg: string;
} {
  // Only the operator name identifies its kind. Arguments can name other operators.
  const l = op.trim().split(/[\s[(:]/, 1)[0].toLowerCase();
  if (l.includes("scan") || l.includes("source") || l.includes("parquet") || l.includes("iceberg")) {
    return { category: "scan", accent: "var(--ok)", badgeBg: "var(--ok-soft)", badgeFg: "var(--ok-text)" };
  }
  if (/join(?:exec)?$/.test(l) || l.includes("exchange") || l.includes("broadcast")) {
    return { category: "join", accent: "var(--purple)", badgeBg: "var(--purple-soft)", badgeFg: "var(--purple-text)" };
  }
  if (l.includes("agg") || l.includes("group") || l.includes("distinct")) {
    return { category: "agg", accent: "var(--info)", badgeBg: "var(--info-soft)", badgeFg: "var(--info-text)" };
  }
  if (l.includes("sort") || l.includes("limit") || l.includes("topk") || l.includes("window")) {
    return { category: "sort", accent: "var(--warn)", badgeBg: "var(--warn-soft)", badgeFg: "var(--warn-text)" };
  }
  if (l.includes("filter") || l.includes("project")) {
    return { category: "filter", accent: "var(--ink-3)", badgeBg: "var(--surface-subtle)", badgeFg: "var(--ink-2)" };
  }
  return { category: "other", accent: "var(--border)", badgeBg: "var(--surface-subtle)", badgeFg: "var(--ink-2)" };
}

function buildProfileModel(root: ProfileNodeDto): {
  nodes: EnrichedNode[];
  byId: Map<number, EnrichedNode>;
  rootWall: number;
  totalBytes: number;
  totalPrunedRgs: number;
  totalPrunedFiles: number;
  fileCountsIncomplete: boolean;
  hotspotId: number;
  graphW: number;
  graphH: number;
} {
  const nodes: EnrichedNode[] = [];
  const byId = new Map<number, EnrichedNode>();
  let seq = 0;

  // Goose operator `metrics.wall_time_ms` is exclusive per-operator time.
  // Compute bottom-up inclusive `wallMs` = `selfMs + childWallMs`.
  function walk(n: ProfileNodeDto, depth: number, parentId: number | null): number {
    const id = seq++;
    const childIds: number[] = [];
    let childInclusiveSum = 0;
    const cls = classifyOperator(n.operator);
    const selfMs = Math.max(0, n.metrics.wall_time_ms);
    const entry: EnrichedNode = {
      id,
      node: n,
      depth,
      parentId,
      childrenIds: childIds,
      wallMs: selfMs,
      childWallMs: 0,
      selfMs,
      totalSharePct: 0,
      selfSharePct: 0,
      ...cls,
      isHotspot: false,
      x: 0,
      y: 0,
    };
    nodes.push(entry);
    byId.set(id, entry);

    for (const c of n.children || []) {
      const cid = walk(c, depth + 1, id);
      childIds.push(cid);
      childInclusiveSum += byId.get(cid)!.wallMs;
    }

    entry.childWallMs = childInclusiveSum;
    entry.wallMs = selfMs + childInclusiveSum;
    return id;
  }

  walk(root, 0, null);

  const rootWall = Math.max(byId.get(0)?.wallMs ?? 0, 0.001);

  let hotspotId = 0;
  let maxSelf = -1;
  let totalBytes = 0;
  let totalPrunedRgs = 0;
  let totalPrunedFiles = 0;
  let fileCountsIncomplete = false;
  for (const en of nodes) {
    en.totalSharePct = Math.min(100, (en.wallMs / rootWall) * 100);
    en.selfSharePct = Math.min(100, (en.selfMs / rootWall) * 100);
    totalBytes += en.node.metrics.bytes_scanned;
    totalPrunedRgs += en.node.metrics.pruned_row_groups;
    totalPrunedFiles += en.node.metrics.pruned_files;
    fileCountsIncomplete ||= en.node.metrics.file_counts_incomplete === true;
    if (en.selfMs > maxSelf) {
      maxSelf = en.selfMs;
      hotspotId = en.id;
    }
  }
  const hot = byId.get(hotspotId);
  if (hot && nodes.length > 1) hot.isHotspot = true;

  // Subtree width calculation for clean centered 2D DAG layout
  const subWidth = new Map<number, number>();
  function measure(id: number): number {
    const en = byId.get(id)!;
    if (en.childrenIds.length === 0) {
      subWidth.set(id, NODE_W);
      return NODE_W;
    }
    const w =
      en.childrenIds.reduce((acc, cid) => acc + measure(cid), 0) +
      GAP_X * (en.childrenIds.length - 1);
    const res = Math.max(NODE_W, w);
    subWidth.set(id, res);
    return res;
  }
  measure(0);

  let maxRight = 0;
  let maxBottom = 0;
  const PAD = 28;

  function place(id: number, leftX: number, topY: number) {
    const en = byId.get(id)!;
    const sw = subWidth.get(id) ?? NODE_W;
    en.x = leftX + (sw - NODE_W) / 2;
    en.y = topY;
    maxRight = Math.max(maxRight, en.x + NODE_W);
    maxBottom = Math.max(maxBottom, en.y + NODE_H);

    if (en.childrenIds.length > 0) {
      const childrenTotalW =
        en.childrenIds.reduce((acc, cid) => acc + (subWidth.get(cid) ?? NODE_W), 0) +
        GAP_X * (en.childrenIds.length - 1);
      let cursor = leftX + (sw - childrenTotalW) / 2;
      for (const cid of en.childrenIds) {
        const cw = subWidth.get(cid) ?? NODE_W;
        place(cid, cursor, topY + NODE_H + GAP_Y);
        cursor += cw + GAP_X;
      }
    }
  }
  place(0, PAD, PAD);

  return {
    nodes,
    byId,
    rootWall,
    totalBytes,
    totalPrunedRgs,
    totalPrunedFiles,
    fileCountsIncomplete,
    hotspotId,
    graphW: maxRight + PAD,
    graphH: maxBottom + PAD,
  };
}

function OperatorDetailPane({ entry, rootWall }: { entry: EnrichedNode; rootWall: number }) {
  const m = entry.node.metrics;
  const pruning = [
    m.pruned_row_groups > 0 && `${fmtNum(m.pruned_row_groups)} row group${m.pruned_row_groups === 1 ? "" : "s"} pruned`,
    fmtPrunedFiles(m.pruned_files, m.file_counts_incomplete),
  ]
    .filter(Boolean)
    .join(" · ");
  const selectivity = m.rows_in > 0 ? (m.rows_out / m.rows_in) * 100 : null;
  const selfRatio = entry.wallMs > 0 ? (entry.selfMs / entry.wallMs) * 100 : 100;
  const st = m.scan_timing;

  return (
    <div
      className="flex h-full w-[310px] shrink-0 flex-col overflow-y-auto p-3.5"
      style={{ background: "var(--surface-subtle)", borderLeft: "1px solid var(--border-soft)" }}
    >
      <div className="mb-2 flex items-start justify-between gap-2">
        <div className="min-w-0">
          <div className="mb-1 flex flex-wrap items-center gap-1.5">
            <span className="pill" style={{ background: entry.badgeBg, color: entry.badgeFg }}>
              {entry.category.toUpperCase()}
            </span>
            {entry.isHotspot && <span className="pill err">HOTSPOT</span>}
          </div>
          <div className="mono break-words text-[13px] font-extrabold" style={{ color: "var(--ink)" }}>
            {entry.node.operator}
          </div>
        </div>
      </div>

      {/* Time Breakdown */}
      <div
        className="mb-3 rounded p-3"
        style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}
      >
        <div className="mb-1.5 flex items-center justify-between text-[11px]" style={{ color: "var(--ink-3)" }}>
          <span className="mono font-bold uppercase">Time Breakdown</span>
          <span className="mono font-bold" style={{ color: "var(--ink)" }}>
            {entry.totalSharePct.toFixed(1)}% of operator time
          </span>
        </div>
        <div className="bar-track mb-2" style={{ height: 8 }}>
          <div className="bar-seg" style={{ width: `${selfRatio}%`, background: entry.accent }} title="Exclusive self time" />
          <div className="bar-seg" style={{ width: `${100 - selfRatio}%`, background: "var(--border-soft)" }} title="Children time" />
        </div>
        <div className="grid grid-cols-2 gap-2 text-[11.5px]">
          <div>
            <div style={{ color: "var(--ink-3)" }}>Self (Exclusive)</div>
            <div className="mono font-bold" style={{ color: "var(--ink)" }}>
              {fmtMs(entry.selfMs)} ({((entry.selfMs / rootWall) * 100).toFixed(1)}%)
            </div>
          </div>
          <div>
            <div style={{ color: "var(--ink-3)" }}>Total (Inclusive)</div>
            <div className="mono font-bold" style={{ color: "var(--ink)" }}>
              {fmtMs(entry.wallMs)}
            </div>
          </div>
        </div>
      </div>

      {/* Cardinality & Throughput Grid */}
      <div className="mb-3 grid grid-cols-2 gap-2 text-[11.5px]">
        <div className="rounded p-2.5" style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}>
          <div style={{ color: "var(--ink-3)" }}>Rows In → Out</div>
          <div className="mono mt-0.5 font-bold" style={{ color: "var(--ink)" }}>
            {fmtNum(m.rows_in)} → {fmtNum(m.rows_out)}
          </div>
        </div>
        <div className="rounded p-2.5" style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}>
          <div style={{ color: "var(--ink-3)" }}>Selectivity</div>
          <div className="mono mt-0.5 font-bold" style={{ color: "var(--ink)" }}>
            {selectivity != null ? `${selectivity.toFixed(1)}%` : "—"}
          </div>
        </div>
        <div className="rounded p-2.5" style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}>
          <div style={{ color: "var(--ink-3)" }}>Batches / Morsels</div>
          <div className="mono mt-0.5 font-bold" style={{ color: "var(--ink)" }}>
            {fmtNum(m.batches_out)} / {fmtNum(m.morsels_processed)}
          </div>
        </div>
        <div className="rounded p-2.5" style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}>
          <div style={{ color: "var(--ink-3)" }}>Bytes Scanned</div>
          <div className="mono mt-0.5 font-bold" style={{ color: "var(--ink)" }}>
            {fmtBytes(m.bytes_scanned)}
          </div>
        </div>
      </div>

      {/* Pruning */}
      {pruning && (
        <div
          className="mb-3 flex flex-wrap gap-1.5 rounded p-2.5"
          style={{ background: "var(--ok-soft)", color: "var(--ok-text)" }}
        >
          <span className="mono text-[11px] font-bold">{pruning}</span>
        </div>
      )}

      {/* ScanTiming Telemetry */}
      {st && (
        <div
          className="rounded p-3 text-[11.5px]"
          style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}
        >
          <div className="mono mb-2 text-[10.5px] font-bold uppercase" style={{ color: "var(--ink-3)" }}>
            Scan Timing &amp; Split Claims
          </div>
          <div className="flex flex-col gap-1.5">
            <div className="flex justify-between">
              <span style={{ color: "var(--ink-3)" }}>Source CPU</span>
              <span className="mono font-bold">
                {st.sampled_source_cpu_ms != null ? fmtMs(st.sampled_source_cpu_ms) : "—"}
              </span>
            </div>
            <div className="flex justify-between">
              <span style={{ color: "var(--ink-3)" }}>Source Wall</span>
              <span className="mono font-bold">{fmtMs(st.sampled_source_wall_ms)}</span>
            </div>
            <div className="flex justify-between">
              <span style={{ color: "var(--ink-3)" }}>Split Claims</span>
              <span className="mono font-bold">
                {fmtNum(st.claim_calls)} ({fmtMs(st.claim_ms)})
              </span>
            </div>
            <div className="flex justify-between">
              <span style={{ color: "var(--ink-3)" }}>Read Intervals</span>
              <span className="mono font-bold">{fmtNum(st.read_intervals)}</span>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

export function fragmentAttempts(job?: JobRecord | null) {
  return [job?.progress?.fragment_attempts, job?.progress?.attempts, job?.attempts]
    .find((attempts) => attempts?.length) ?? [];
}

export function FragmentAttemptsTable({ job, framed = false }: { job?: JobRecord | null; framed?: boolean }) {
  const attempts = fragmentAttempts(job);
  if (attempts.length === 0) {
    return (
      <div className={framed ? "text-[12px]" : "p-6 text-center text-[12px]"} style={{ color: "var(--ink-3)" }}>
        No distributed fragment attempts recorded.
      </div>
    );
  }
  return (
    <div
      className={framed ? "overflow-x-auto rounded" : "min-w-0 flex-1 overflow-auto"}
      style={framed ? { border: "1px solid var(--border-soft)" } : undefined}
    >
      <table className="goose-table">
        <thead>
          <tr>
            <th>Stage</th>
            <th>Shard</th>
            <th>Attempt</th>
            <th>Worker</th>
            <th>Status</th>
            <th className="num">Splits</th>
            <th className="num">Output Chunks</th>
          </tr>
        </thead>
        <tbody>
          {attempts.map((f, idx) => (
            <tr key={idx}>
              <td className="mono font-semibold" style={{ color: "var(--ink)" }}>
                Stage {f.stage}
              </td>
              <td className="mono">
                {f.shard}/{f.width}
              </td>
              <td>
                <span className={`pill ${f.replay ? "warn" : ""}`}>
                  #{f.attempt}
                  {f.replay ? " · Replay" : ""}
                </span>
              </td>
              <td className="mono font-semibold" style={{ color: "var(--ink)" }}>
                {f.worker}
              </td>
              <td>
                <span className={`pill ${f.committed ? "ok" : "err"}`}>
                  {f.committed ? "Committed" : f.error || f.failed_at_ms != null ? "Failed" : "Superseded"}
                </span>
                {f.error && <div className="mt-1 max-w-sm whitespace-normal break-words">{f.error}</div>}
              </td>
              <td className="mono num">{fmtNum(f.scanned_splits)}</td>
              <td className="mono num">{fmtNum(f.output_chunks)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function JobDiagnosticsStrip({
  job,
  sandbox,
}: {
  job?: JobRecord | null;
  sandbox?: SandboxPosture | null;
}) {
  const telemetry = summarizeExecutionTelemetry(job, sandbox);
  if (!job || !telemetry) return null;
  const prog = job.progress;
  const queueMs =
    job.submitted_at_ms != null &&
    job.started_at_ms != null &&
    job.started_at_ms >= job.submitted_at_ms
      ? job.started_at_ms - job.submitted_at_ms
      : null;
  const charged = prog?.charged_scan_bytes;
  const enc = job.encode_report;

  return (
    <div
      id="profile-memory-spill-strip"
      className="flex flex-wrap items-center gap-1.5 px-4 py-1.5 text-[11px]"
      style={{ background: "var(--surface-subtle)", borderBottom: "1px solid var(--border-faint)" }}
    >
      <span className="pill accent">
        {telemetry.activeWorkers > 0
          ? `Distributed · ${telemetry.activeWorkers} workers`
          : fragmentAttempts(job).length > 0 ? "Distributed" : `Engine: ${telemetry.routingLabel}`}
      </span>
      <span className="pill">Elapsed {fmtMs(telemetry.wallMs)}</span>
      {telemetry.rowsScanned > 0 && <span className="pill">Scanned {fmtNum(telemetry.rowsScanned)} rows</span>}
      {telemetry.bytesScanned > 0 && <span className="pill">Job scan {fmtBytes(telemetry.bytesScanned)}</span>}
      <span className="pill">
        Mem Budget {telemetry.memoryLimitBytes != null ? fmtBytes(telemetry.memoryLimitBytes) : "Auto"}
      </span>
      {telemetry.isSpilled ? (
        <span className="pill warn">
          Spill {telemetry.spilledBytes > 0 ? fmtBytes(telemetry.spilledBytes) : "Result spilled"}
        </span>
      ) : (
        <span className="pill ok">Spill 0 B (In-Memory)</span>
      )}
      {job.stage_execution_mode && (
        <span className="pill info">Stage: {String(job.stage_execution_mode)}</span>
      )}
      {queueMs != null && <span className="pill">Queue {fmtMs(queueMs)}</span>}
      {charged != null && charged > 0 && (
        <span className="pill">
          Charged {fmtBytes(charged)}
          {job.bytes_scanned > 0 ? ` (Out ${fmtBytes(job.bytes_scanned)})` : ""}
        </span>
      )}
      {enc && (
        <span className="pill">
          Encode {enc.profile ?? enc.format ?? "parquet"}
          {enc.codec ? `/${enc.codec}` : ""}
          {enc.bytes_written != null ? ` · ${fmtBytes(enc.bytes_written)}` : ""}
          {enc.compression_ratio != null && enc.compression_ratio > 0
            ? ` (${enc.compression_ratio.toFixed(2)}x)`
            : ""}
        </span>
      )}
    </div>
  );
}

export function ProfileDag({
  profile,
  onSelect,
  unknownAttributionLabel,
  job,
  sandbox,
  running = false,
}: {
  profile: ProfileNodeDto | null | undefined;
  onSelect?: (node: ProfileNodeDto) => void;
  unknownAttributionLabel?: string;
  job?: JobRecord | null;
  sandbox?: SandboxPosture | null;
  running?: boolean;
}) {
  const [viewMode, setViewMode] = useState<"graph" | "flame" | "table" | "fragments" | "shuffle">("graph");
  const [selectedId, setSelectedId] = useState<number | null>(null);
  const [zoom, setZoom] = useState<number>(1);
  const [sortKey, setSortKey] = useState<"self" | "wall" | "rows" | "bytes">("self");
  const [panning, setPanning] = useState(false);

  const canvasRef = useRef<HTMLDivElement | null>(null);
  const panOriginRef = useRef<{ x: number; y: number; sl: number; st: number } | null>(null);

  const model = useMemo(() => (profile ? buildProfileModel(profile) : null), [profile]);
  const shuffleSummary = useMemo(() => summarizeShuffle(profile?.shuffle), [profile?.shuffle]);
  const maxExchangeWire = useMemo(() => {
    if (!shuffleSummary) return 0;
    let m = 0;
    for (const ex of shuffleSummary.byExchange.values()) {
      if (ex.wireBytes > m) m = ex.wireBytes;
    }
    return m;
  }, [shuffleSummary]);
  const fragmentCount = fragmentAttempts(job).length;

  const fitToScreen = useCallback(() => {
    const el = canvasRef.current;
    if (!el || !model) return;
    const vw = Math.max(200, el.clientWidth - 24);
    const vh = Math.max(160, el.clientHeight - 24);
    const ratio = Math.min(vw / model.graphW, vh / model.graphH, 1.15);
    setZoom(Math.max(0.45, Number(ratio.toFixed(2))));
  }, [model]);

  if (!profile || !model) {
    if (running && job) {
      const prog = job.progress;
      const pct =
        prog && prog.splits_total > 0
          ? Math.min(100, Math.round((prog.splits_done / prog.splits_total) * 100))
          : null;
      return (
        <div className="flex h-full min-h-[260px] flex-col overflow-hidden">
          <JobDiagnosticsStrip job={job} sandbox={sandbox} />
          <div className="flex flex-col gap-3 p-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <span className="pill info">{prog?.phase || job.state || "RUNNING"}</span>
                {prog && prog.total_stages > 0 && (
                  <span className="mono text-[12px] font-bold">
                    Stage {prog.current_stage} / {prog.total_stages}
                  </span>
                )}
              </div>
              <div className="mono flex flex-wrap items-center gap-3 text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                {prog && prog.active_workers > 0 && <span>{prog.active_workers} active workers</span>}
                {prog && prog.bytes_scanned > 0 && <span>Scan {fmtBytes(prog.bytes_scanned)}</span>}
                {prog && prog.rows_scanned > 0 && <span>{fmtNum(prog.rows_scanned)} rows</span>}
                {prog && prog.spilled_bytes > 0 && (
                  <span style={{ color: "var(--warn-text)" }}>Spill {fmtBytes(prog.spilled_bytes)}</span>
                )}
              </div>
            </div>
            {pct != null && (
              <div className="flex items-center gap-2">
                <div className="bar-track flex-1" style={{ height: 8 }}>
                  <div className="bar-seg" style={{ width: `${pct}%`, background: "var(--info)" }} />
                </div>
                <span className="mono text-[11px] font-bold">
                  {prog?.splits_done}/{prog?.splits_total} splits ({pct}%)
                </span>
              </div>
            )}
          </div>
          {fragmentCount > 0 && <FragmentAttemptsTable job={job} />}
        </div>
      );
    }

    return (
      <div className="flex h-full flex-col">
        <JobDiagnosticsStrip job={job} sandbox={sandbox} />
        {fragmentCount > 0 ? (
          <>
            <h3 className="px-4 py-2 text-[12.5px] font-bold">Fragment attempts ({fragmentCount})</h3>
            <FragmentAttemptsTable job={job} />
          </>
        ) : (
          <div className="p-8 text-center text-[12.5px]" style={{ color: "var(--ink-3)" }}>
            No execution profile recorded for this query. Run a query or <code>EXPLAIN ANALYZE</code> to inspect the White-Box Profile DAG.
          </div>
        )}
      </div>
    );
  }

  const effectiveSelectedId = selectedId != null && model.byId.has(selectedId) ? selectedId : model.hotspotId;
  const activeEntry = model.byId.get(effectiveSelectedId) ?? model.nodes[0];
  const hotspot = model.byId.get(model.hotspotId);
  const prunedFiles = fmtPrunedFiles(
    model.totalPrunedFiles,
    model.fileCountsIncomplete || job?.file_counts_incomplete,
  );

  const sortedNodes = [...model.nodes].sort((a, b) => {
    if (sortKey === "self") return b.selfMs - a.selfMs;
    if (sortKey === "wall") return b.wallMs - a.wallMs;
    if (sortKey === "rows") return b.node.metrics.rows_out - a.node.metrics.rows_out;
    return b.node.metrics.bytes_scanned - a.node.metrics.bytes_scanned;
  });

  return (
    <div className="flex h-full min-h-[320px] flex-col overflow-hidden">
      <JobDiagnosticsStrip job={job} sandbox={sandbox} />

      {/* Top Profile Summary & Mode Switcher */}
      <div
        className="flex flex-wrap items-center justify-between gap-2 px-4 py-2"
        style={{ background: "var(--bg)", borderBottom: "1px solid var(--border-soft)" }}
      >
        <div className="flex flex-wrap items-center gap-2 text-[11.5px]">
          <span className="pill ok" title="Parallel operators can overlap, so their times can add up to more than elapsed time.">
            Operator time (sum) {fmtMs(model.nodes[0].wallMs)}
          </span>
          <span className="pill">{model.nodes.length} operators</span>
          {hotspot && (
            <button
              className="pill err cursor-pointer"
              onClick={() => { setSelectedId(hotspot.id); onSelect?.(hotspot.node); }}
              title="Click to inspect hotspot operator"
            >
              Hotspot: {hotspot.node.operator.slice(0, 26)} ({fmtMs(hotspot.selfMs)})
            </button>
          )}
          {model.totalBytes > 0 && <span className="pill info">Operator scan (sum) {fmtBytes(model.totalBytes)}</span>}
          {shuffleSummary && (
            <button
              className="pill warn cursor-pointer"
              onClick={() => setViewMode("shuffle")}
              title="Click to open Shuffle Heatmap"
            >
              Shuffle {fmtBytes(shuffleSummary.totalWireBytes)}
            </button>
          )}
          {model.totalPrunedRgs > 0 && (
            <span className="pill accent">{fmtNum(model.totalPrunedRgs)} RGs pruned</span>
          )}
          {prunedFiles && <span className="pill accent">{prunedFiles}</span>}
        </div>

        <div className="flex items-center gap-2">
          {viewMode === "graph" && (
            <div className="flex items-center gap-1">
              <button
                className="icon-btn !h-6 !w-6"
                title="Zoom out"
                onClick={() => setZoom((z) => Math.max(0.45, +(z - 0.15).toFixed(2)))}
              >
                <ZoomOut size={13} />
              </button>
              <span className="mono w-[40px] text-center text-[11px]" style={{ color: "var(--ink-3)" }}>
                {Math.round(zoom * 100)}%
              </span>
              <button
                className="icon-btn !h-6 !w-6"
                title="Zoom in"
                onClick={() => setZoom((z) => Math.min(1.6, +(z + 0.15).toFixed(2)))}
              >
                <ZoomIn size={13} />
              </button>
              <button className="icon-btn !h-6 !w-6" title="Fit to screen" onClick={fitToScreen}>
                <Scan size={12} />
              </button>
              <button className="icon-btn !h-6 !w-6" title="Reset 100%" onClick={() => setZoom(1)}>
                <Maximize2 size={12} />
              </button>
            </div>
          )}

          <div className="nb-seg">
            <button className={viewMode === "graph" ? "active" : ""} onClick={() => setViewMode("graph")}>
              <GitBranch size={11} />
              Graph
            </button>
            <button className={viewMode === "flame" ? "active" : ""} onClick={() => setViewMode("flame")}>
              <Flame size={11} />
              Flame
            </button>
            <button className={viewMode === "table" ? "active" : ""} onClick={() => setViewMode("table")}>
              <TableProperties size={11} />
              Table
            </button>
            <button className={viewMode === "fragments" ? "active" : ""} onClick={() => setViewMode("fragments")}>
              <Layers size={11} />
              Fragments{fragmentCount > 0 ? ` (${fragmentCount})` : ""}
            </button>
            {shuffleSummary && (
              <button className={viewMode === "shuffle" ? "active" : ""} onClick={() => setViewMode("shuffle")}>
                <Grid3x3 size={11} />
                Shuffle
              </button>
            )}
          </div>
        </div>
      </div>

      {/* Main Content Split (Graph/Flame + Right Operator Inspector) */}
      <div className="flex min-h-0 flex-1 overflow-hidden">
        {viewMode === "graph" && (
          <>
            <div
              ref={canvasRef}
              className={`min-w-0 flex-1 overflow-auto ${panning ? "cursor-grabbing select-none" : "cursor-grab"}`}
              style={{
                background:
                  "radial-gradient(var(--border-soft) 1px, transparent 1px), var(--code-bg)",
                backgroundSize: "18px 18px",
              }}
              onWheel={(e) => {
                if (e.ctrlKey || e.metaKey) {
                  e.preventDefault();
                  const delta = e.deltaY < 0 ? 0.1 : -0.1;
                  setZoom((z) => Math.min(1.6, Math.max(0.45, +(z + delta).toFixed(2))));
                }
              }}
              onMouseDown={(e) => {
                if ((e.target as HTMLElement).closest("button")) return;
                const el = canvasRef.current;
                if (!el) return;
                setPanning(true);
                panOriginRef.current = { x: e.clientX, y: e.clientY, sl: el.scrollLeft, st: el.scrollTop };
              }}
              onMouseMove={(e) => {
                if (!panning || !panOriginRef.current || !canvasRef.current) return;
                canvasRef.current.scrollLeft = panOriginRef.current.sl - (e.clientX - panOriginRef.current.x);
                canvasRef.current.scrollTop = panOriginRef.current.st - (e.clientY - panOriginRef.current.y);
              }}
              onMouseUp={() => {
                setPanning(false);
                panOriginRef.current = null;
              }}
              onMouseLeave={() => {
                setPanning(false);
                panOriginRef.current = null;
              }}
            >
              <div
                style={{
                  width: model.graphW * zoom,
                  height: model.graphH * zoom,
                  position: "relative",
                  margin: "0 auto",
                }}
              >
                <div
                  style={{
                    width: model.graphW,
                    height: model.graphH,
                    transform: `scale(${zoom})`,
                    transformOrigin: "top left",
                    position: "relative",
                  }}
                >
                  {/* Curved Bezier Dataflow Edges */}
                  <svg
                    width={model.graphW}
                    height={model.graphH}
                    className="pointer-events-none absolute inset-0"
                  >
                    {model.nodes.map((en) =>
                      en.childrenIds.map((cid) => {
                        const child = model.byId.get(cid)!;
                        const x1 = child.x + NODE_W / 2;
                        const y1 = child.y;
                        const x2 = en.x + NODE_W / 2;
                        const y2 = en.y + NODE_H;
                        const midY = (y1 + y2) / 2;
                        const d = `M ${x1} ${y1} C ${x1} ${midY}, ${x2} ${midY}, ${x2} ${y2}`;
                        const rows = child.node.metrics.rows_out;
                        const exId = extractExchangeId(child.node.operator);
                        const exStats = exId && shuffleSummary ? shuffleSummary.byExchange.get(exId) : undefined;
                        const heatIntensity =
                          exStats && maxExchangeWire > 0 ? exStats.wireBytes / maxExchangeWire : 0;
                        const strokeW = exStats
                          ? 2.2 + heatIntensity * 2.2
                          : rows > 100_000
                            ? 2.6
                            : rows > 1_000
                              ? 2.0
                              : 1.5;
                        const labelX = (x1 + x2) / 2;
                        const labelY = midY;
                        const activeEdge = effectiveSelectedId === en.id || effectiveSelectedId === cid;
                        const edgeStroke = exStats
                          ? heatStrokeColor(heatIntensity)
                          : activeEdge
                            ? "var(--border)"
                            : "var(--border-soft)";
                        const badgeText = exStats
                          ? `${fmtNum(rows)} · ${fmtBytes(exStats.wireBytes)}`
                          : `${fmtNum(rows)} rows`;
                        const badgeW = Math.max(76, badgeText.length * 6.4 + 14);
                        return (
                          <g key={`${en.id}-${cid}`}>
                            <path
                              d={d}
                              fill="none"
                              stroke={edgeStroke}
                              strokeWidth={activeEdge ? strokeW + 0.6 : strokeW}
                            />
                            {/* Upward flow arrow into parent */}
                            <polygon
                              points={`${x2},${y2} ${x2 - 4.5},${y2 + 7} ${x2 + 4.5},${y2 + 7}`}
                              fill={exStats ? edgeStroke : activeEdge ? "var(--border)" : "var(--ink-muted)"}
                            />
                            {/* Row / shuffle byte badge on edge */}
                            <rect
                              x={labelX - badgeW / 2}
                              y={labelY - 10}
                              width={badgeW}
                              height={18}
                              rx="4"
                              fill="var(--surface)"
                              stroke={exStats ? edgeStroke : "var(--border-soft)"}
                            />
                            <text
                              x={labelX}
                              y={labelY + 3}
                              textAnchor="middle"
                              fill="var(--ink-2)"
                              fontSize="10"
                              fontWeight="600"
                              fontFamily="var(--font-mono)"
                            >
                              {badgeText}
                            </text>
                          </g>
                        );
                      }),
                    )}
                  </svg>

                  {/* Operator Node Cards */}
                  {model.nodes.map((en) => {
                    const selected = effectiveSelectedId === en.id;
                    const m = en.node.metrics;
                    return (
                      <button
                        key={en.id}
                        type="button"
                        onClick={() => { setSelectedId(en.id); onSelect?.(en.node); }}
                        style={{
                          position: "absolute",
                          left: en.x,
                          top: en.y,
                          width: NODE_W,
                          height: NODE_H,
                          background: "var(--surface)",
                          border: `${selected ? "2px" : "1.5px"} solid ${
                            en.isHotspot ? "var(--err)" : selected ? "var(--border)" : "var(--border-soft)"
                          }`,
                          borderLeft: `4px solid ${en.accent}`,
                          borderRadius: "var(--radius)",
                          padding: "9px 11px",
                          textAlign: "left",
                          display: "flex",
                          flexDirection: "column",
                          justifyContent: "space-between",
                          cursor: "pointer",
                        }}
                      >
                        <div className="flex items-start justify-between gap-1.5">
                          <span
                            className="mono truncate text-[12px] font-bold"
                            style={{ color: "var(--ink)" }}
                            title={en.node.operator}
                          >
                            {en.node.operator}
                          </span>
                          <span
                            className={`pill shrink-0 !px-1.5 !py-0 !text-[9.5px] ${
                              en.isHotspot ? "err" : ""
                            }`}
                          >
                            {en.selfSharePct.toFixed(0)}%
                          </span>
                        </div>

                        {unknownAttributionLabel && !en.node.local_operator_ids?.length && <span className="text-[10px]">{unknownAttributionLabel}</span>}
                        <div className="flex flex-col gap-1">
                          <div className="bar-track" style={{ height: 5 }}>
                            <div
                              className="bar-seg"
                              style={{
                                width: `${Math.max(4, en.totalSharePct)}%`,
                                background: en.accent,
                              }}
                            />
                          </div>
                          <div
                            className="mono flex items-center justify-between text-[10.5px]"
                            style={{ color: "var(--ink-3)" }}
                          >
                            <span>
                              Self <strong style={{ color: "var(--ink)" }}>{fmtMs(en.selfMs)}</strong>
                            </span>
                            <span>Tot {fmtMs(en.wallMs)}</span>
                          </div>
                        </div>

                        <div
                          className="mono flex items-center justify-between text-[10.5px]"
                          style={{ color: "var(--ink-3)" }}
                        >
                          <span>{fmtNum(m.rows_out)} rows</span>
                          <span>
                            {(() => {
                              if (m.bytes_scanned > 0) return fmtBytes(m.bytes_scanned);
                              const exId = extractExchangeId(en.node.operator);
                              const exStats = exId && shuffleSummary ? shuffleSummary.byExchange.get(exId) : undefined;
                              if (exStats) return `Shuffle ${fmtBytes(exStats.wireBytes)}`;
                              return `${fmtNum(m.morsels_processed)} morsels`;
                            })()}
                          </span>
                        </div>
                      </button>
                    );
                  })}
                </div>
              </div>
            </div>
            <OperatorDetailPane entry={activeEntry} rootWall={model.rootWall} />
          </>
        )}

        {viewMode === "flame" && (
          <>
            <div className="min-w-0 flex-1 overflow-auto">
              <table className="goose-table">
                <thead>
                  <tr>
                    <th>Operator Hierarchy</th>
                    <th className="w-[240px]">Time Share (Self vs Total)</th>
                    <th className="num">Self</th>
                    <th className="num">Total</th>
                    <th className="num">Rows Out</th>
                    <th className="num">Scanned</th>
                  </tr>
                </thead>
                <tbody>
                  {model.nodes.map((en) => (
                    <tr
                      key={en.id}
                      className={`cursor-pointer ${effectiveSelectedId === en.id ? "selected" : ""}`}
                      onClick={() => { setSelectedId(en.id); onSelect?.(en.node); }}
                    >
                      <td>
                        <div
                          className="flex items-center gap-2"
                          style={{ paddingLeft: en.depth * 18 }}
                        >
                          <span
                            className="inline-block h-2.5 w-2.5 shrink-0 rounded-sm"
                            style={{ background: en.accent }}
                          />
                          <span className="mono font-semibold" style={{ color: "var(--ink)" }}>
                            {en.node.operator}
                          </span>
                          {unknownAttributionLabel && !en.node.local_operator_ids?.length && <span>{unknownAttributionLabel}</span>}
                          {en.isHotspot && <span className="pill err !py-0">HOTSPOT</span>}
                        </div>
                      </td>
                      <td>
                        <div className="bar-track" style={{ height: 9 }}>
                          <div
                            className="bar-seg"
                            style={{ width: `${en.selfSharePct}%`, background: en.accent }}
                            title={`Self ${fmtMs(en.selfMs)}`}
                          />
                          <div
                            className="bar-seg"
                            style={{
                              width: `${Math.max(0, en.totalSharePct - en.selfSharePct)}%`,
                              background: en.accent,
                              opacity: 0.28,
                            }}
                            title={`Children ${fmtMs(en.childWallMs)}`}
                          />
                        </div>
                      </td>
                      <td className="mono num font-bold" style={{ color: "var(--ink)" }}>
                        {fmtMs(en.selfMs)}
                      </td>
                      <td className="mono num">{fmtMs(en.wallMs)}</td>
                      <td className="mono num">{fmtNum(en.node.metrics.rows_out)}</td>
                      <td className="mono num">{fmtBytes(en.node.metrics.bytes_scanned)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <OperatorDetailPane entry={activeEntry} rootWall={model.rootWall} />
          </>
        )}

        {viewMode === "table" && (
          <div className="min-w-0 flex-1 overflow-auto">
            <div className="flex items-center justify-between px-4 py-2" style={{ borderBottom: "1px solid var(--border-faint)" }}>
              <span className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                Operators ranked by bottleneck metric
              </span>
              <div className="nb-seg">
                {(
                  [
                    ["self", "Self Time"],
                    ["wall", "Total Time"],
                    ["rows", "Rows Out"],
                    ["bytes", "Scanned"],
                  ] as const
                ).map(([k, label]) => (
                  <button key={k} className={sortKey === k ? "active" : ""} onClick={() => setSortKey(k)}>
                    {label}
                  </button>
                ))}
              </div>
            </div>
            <table className="goose-table">
              <thead>
                <tr>
                  <th>Rank</th>
                  <th>Operator</th>
                  <th>Class</th>
                  <th className="num">Self Time</th>
                  <th className="num">Self %</th>
                  <th className="num">Total Time</th>
                  <th className="num">Rows In → Out</th>
                  <th className="num">Morsels</th>
                  <th className="num">Scanned</th>
                </tr>
              </thead>
              <tbody>
                {sortedNodes.map((en, idx) => (
                  <tr key={en.id}>
                    <td className="mono font-bold">#{idx + 1}</td>
                    <td className="mono font-semibold" style={{ color: "var(--ink)" }}>
                      {en.node.operator}
                      {en.isHotspot && <span className="pill err ml-2 !py-0">HOTSPOT</span>}
                    </td>
                    <td>
                      <span className="pill" style={{ background: en.badgeBg, color: en.badgeFg }}>
                        {en.category.toUpperCase()}
                      </span>
                    </td>
                    <td className="mono num font-bold" style={{ color: "var(--ink)" }}>
                      {fmtMs(en.selfMs)}
                    </td>
                    <td className="mono num">{en.selfSharePct.toFixed(1)}%</td>
                    <td className="mono num">{fmtMs(en.wallMs)}</td>
                    <td className="mono num">
                      {fmtNum(en.node.metrics.rows_in)} → {fmtNum(en.node.metrics.rows_out)}
                    </td>
                    <td className="mono num">{fmtNum(en.node.metrics.morsels_processed)}</td>
                    <td className="mono num">{fmtBytes(en.node.metrics.bytes_scanned)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {viewMode === "fragments" && <FragmentAttemptsTable job={job} />}

        {viewMode === "shuffle" && profile.shuffle && (
          <div className="min-w-0 flex-1 overflow-auto">
            <ShuffleHeatmap shuffle={profile.shuffle} />
          </div>
        )}
      </div>
    </div>
  );
}

export function RboTraceView({ trace }: { trace: RboTraceDto[] | null | undefined }) {
  if (!trace || trace.length === 0) {
    return (
      <div className="p-6 text-center text-[12.5px]" style={{ color: "var(--ink-3)" }}>
        No optimizer rule trace captured for this statement.
      </div>
    );
  }
  return (
    <div className="overflow-auto">
      <table className="goose-table">
        <thead>
          <tr>
            <th>Iter</th>
            <th>Rule</th>
            <th>Outcome</th>
            <th>Plan Snapshot</th>
          </tr>
        </thead>
        <tbody>
          {trace.map((row, idx) => (
            <tr key={idx}>
              <td className="mono">#{row.iteration}</td>
              <td className="mono font-semibold" style={{ color: "var(--ink)" }}>
                {row.rule}
              </td>
              <td>
                <span className={`pill ${row.changed ? "ok" : ""}`}>
                  {row.changed ? "REWRITTEN" : "NO-OP"}
                </span>
              </td>
              <td>
                <pre
                  className="mono m-0 max-w-[680px] overflow-x-auto whitespace-pre-wrap text-[11px]"
                  style={{ color: "var(--ink-2)" }}
                >
                  {row.plan_after}
                </pre>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function PlansTabs({
  logical,
  optimized,
  physical,
}: {
  logical?: string | null;
  optimized?: string | null;
  physical?: string | null;
}) {
  const [tab, setTab] = useState<"physical" | "optimized" | "logical">("physical");
  const current =
    tab === "physical" ? physical : tab === "optimized" ? optimized : logical;

  if (!logical && !optimized && !physical) {
    return (
      <div className="p-6 text-center text-[12.5px]" style={{ color: "var(--ink-3)" }}>
        No logical or physical plans available for this job.
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-3 p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="nb-seg">
          <button className={tab === "physical" ? "active" : ""} onClick={() => setTab("physical")}>
            Physical (Costed)
          </button>
          <button className={tab === "optimized" ? "active" : ""} onClick={() => setTab("optimized")}>
            Optimized
          </button>
          <button className={tab === "logical" ? "active" : ""} onClick={() => setTab("logical")}>
            Logical
          </button>
        </div>
      </div>
      {current ? (
        <HighlightedPlan text={current} />
      ) : (
        <div className="text-[12px]" style={{ color: "var(--ink-3)" }}>
          Not available for this statement.
        </div>
      )}
    </div>
  );
}
