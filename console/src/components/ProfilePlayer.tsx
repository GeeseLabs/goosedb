// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import {
  Activity,
  Download,
  FileCode2,
  GitCompare,
  Layers,
  Pause,
  Play,
  RotateCcw,
  ShieldCheck,
  Upload,
  X,
} from "lucide-react";
import { useEffect, useMemo, useRef, useState } from "react";
import { fmtBytes, fmtMs, fmtNum } from "../lib/format";
import {
  diffProfiles,
  type FlowFrame,
  type FlowTimeline,
  fromJobRecord,
  type ParsedProfile,
  parseProfileText,
  type ProfilePlanNode,
  readProfileFile,
  serializeToProfileV1Ndjson,
} from "../lib/profile";
import type { JobRecord } from "../types";
import { OfflineProfile } from "./OfflineProfile";
import { HighlightedSql, PlansTabs, ProfileDag, RboTraceView } from "./ProfileDag";

type PlayerTab = "flow" | "dag" | "timeline" | "plans" | "diff";

export interface ProfilePlayerProps {
  /** Job opened from the Console, shown immediately while the full profile loads. */
  initialJob?: JobRecord | null;
  /** Raw text embedded in an offline HTML capture (`<script id="goose-profile">`). */
  initialRawText?: string | null;
  /** Recent Console jobs for quick one-click loading when connected. */
  recentJobs?: JobRecord[];
  /** Called when the user selects a recent job to load from the server / record. */
  onLoadJob?: (job: JobRecord) => Promise<ParsedProfile | null> | ParsedProfile | null;
  /** True when mounted as a standalone / offline player without the full Console chrome. */
  standalone?: boolean;
}

function triggerDownload(filename: string, content: string, mime = "application/x-ndjson") {
  const blob = new Blob([content], { type: mime });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

function defaultTabFor(profile: ParsedProfile): PlayerTab {
  if (profile.flow && profile.flow.frames.length > 0) return "flow";
  if (profile.profileTree) return "dag";
  if (profile.offlineReport) return "timeline";
  if (profile.header.plans || profile.header.query.sql) return "plans";
  return "dag";
}

function fmtRate(bytesPerSec: number | null): string {
  if (bytesPerSec === null || !Number.isFinite(bytesPerSec)) return "—";
  return `${fmtBytes(bytesPerSec)}/s`;
}

function fmtRowsRate(rowsPerSec: number | null): string {
  if (rowsPerSec === null || !Number.isFinite(rowsPerSec)) return "—";
  if (rowsPerSec >= 1e6) return `${(rowsPerSec / 1e6).toFixed(1)}M/s`;
  if (rowsPerSec >= 1e3) return `${(rowsPerSec / 1e3).toFixed(1)}k/s`;
  return `${Math.round(rowsPerSec)}/s`;
}

function layoutFlowDag(nodes: ProfilePlanNode[]) {
  const byId = new Map<string, ProfilePlanNode>();
  for (const n of nodes) byId.set(n.id, n);

  const depthById = new Map<string, number>();
  const childIds = new Set<string>();
  for (const n of nodes) {
    for (const c of n.children ?? []) childIds.add(c);
  }
  const roots = nodes.filter((n) => !n.parent_id && !childIds.has(n.id));
  const queue: Array<{ id: string; depth: number }> = (roots.length > 0 ? roots : nodes.slice(0, 1)).map(
    (r) => ({ id: r.id, depth: 0 }),
  );
  while (queue.length > 0) {
    const cur = queue.shift()!;
    const prev = depthById.get(cur.id);
    if (prev !== undefined && prev >= cur.depth) continue;
    depthById.set(cur.id, cur.depth);
    const node = byId.get(cur.id);
    for (const cid of node?.children ?? []) {
      queue.push({ id: cid, depth: cur.depth + 1 });
    }
  }
  for (const n of nodes) {
    if (!depthById.has(n.id)) depthById.set(n.id, 0);
  }

  const maxDepth = Math.max(0, ...depthById.values());
  const columns = new Map<number, ProfilePlanNode[]>();
  for (const n of nodes) {
    // Leaves on left (col 0), root on right (col maxDepth) so data flows left -> right.
    const col = maxDepth - (depthById.get(n.id) ?? 0);
    const arr = columns.get(col) ?? [];
    arr.push(n);
    columns.set(col, arr);
  }

  const nodeW = 176;
  const nodeH = 62;
  const gapX = 56;
  const gapY = 22;
  const pad = 24;

  const pos = new Map<string, { x: number; y: number; node: ProfilePlanNode }>();
  let maxRows = 1;
  for (const list of columns.values()) {
    if (list.length > maxRows) maxRows = list.length;
  }
  const totalH = Math.max(220, pad * 2 + maxRows * nodeH + Math.max(0, maxRows - 1) * gapY);
  const totalW = Math.max(480, pad * 2 + (maxDepth + 1) * nodeW + maxDepth * gapX);

  for (const [col, list] of columns.entries()) {
    const colH = list.length * nodeH + Math.max(0, list.length - 1) * gapY;
    const startY = (totalH - colH) / 2;
    list.forEach((node, idx) => {
      pos.set(node.id, {
        x: pad + col * (nodeW + gapX),
        y: startY + idx * (nodeH + gapY),
        node,
      });
    });
  }

  const edges: Array<{ from: string; to: string }> = [];
  for (const n of nodes) {
    for (const cid of n.children ?? []) {
      if (pos.has(cid) && pos.has(n.id)) {
        edges.push({ from: cid, to: n.id });
      }
    }
  }

  return { pos, edges, width: totalW, height: totalH, nodeW, nodeH };
}

function FlowReplayView({
  nodes,
  flow,
  selectedOp,
  onSelectOp,
}: {
  nodes: ProfilePlanNode[];
  flow: FlowTimeline;
  selectedOp: string | null;
  onSelectOp: (opId: string | null) => void;
}) {
  const [frameIdx, setFrameIdx] = useState(0);
  const [playing, setPlaying] = useState(false);
  const [speed, setSpeed] = useState(1);

  useEffect(() => {
    setFrameIdx(0);
    setPlaying(false);
  }, [flow]);

  useEffect(() => {
    if (!playing || flow.frames.length <= 1) return;
    const stepMs = Math.max(30, Math.round(flow.sampleMs / speed));
    const timer = window.setInterval(() => {
      setFrameIdx((prev) => {
        if (prev + 1 >= flow.frames.length) {
          setPlaying(false);
          return prev;
        }
        return prev + 1;
      });
    }, stepMs);
    return () => window.clearInterval(timer);
  }, [playing, speed, flow]);

  const frame: FlowFrame = flow.frames[Math.min(frameIdx, flow.frames.length - 1)];
  const layout = useMemo(() => layoutFlowDag(nodes), [nodes]);
  const selectedState = selectedOp ? frame.operators[selectedOp] : null;
  const selectedNode = selectedOp ? nodes.find((n) => n.id === selectedOp) : null;

  // Build compact sparkline points for Memory & S3.
  const sparkW = 460;
  const sparkH = 56;
  const memPoints = useMemo(() => {
    const maxMem = Math.max(1, flow.peakMemBytes);
    const n = Math.max(1, flow.frames.length - 1);
    return flow.frames
      .map((f, i) => {
        const x = (i / n) * sparkW;
        const y = sparkH - 4 - (f.totalMemBytes / maxMem) * (sparkH - 10);
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(" ");
  }, [flow]);

  const playheadX =
    flow.frames.length > 1 ? (frame.index / (flow.frames.length - 1)) * sparkW : 0;

  return (
    <div className="flex flex-col gap-3">
      {/* Playback Transport Bar */}
      <div
        className="flex flex-wrap items-center gap-3 rounded-md px-3 py-2"
        style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}
      >
        <button
          type="button"
          className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[12px]"
          onClick={() => {
            if (frameIdx >= flow.frames.length - 1) setFrameIdx(0);
            setPlaying((p) => !p);
          }}
        >
          {playing ? <Pause size={13} /> : <Play size={13} />}
          {playing ? "Pause" : "Play"}
        </button>
        <button
          type="button"
          className="soft-btn !h-7 !px-2 !text-[12px]"
          title="Restart playback"
          onClick={() => {
            setPlaying(false);
            setFrameIdx(0);
          }}
        >
          <RotateCcw size={13} />
        </button>

        <div className="flex items-center gap-1">
          {[0.25, 0.5, 1, 2].map((s) => (
            <button
              key={s}
              type="button"
              className={`rounded px-1.5 py-0.5 mono text-[11px] ${
                speed === s ? "font-bold" : "opacity-70 hover:opacity-100"
              }`}
              style={
                speed === s
                  ? { background: "var(--accent-soft)", color: "var(--accent)" }
                  : { color: "var(--ink-2)" }
              }
              onClick={() => setSpeed(s)}
            >
              {s}×
            </button>
          ))}
        </div>

        <input
          type="range"
          aria-label="Timeline scrubber"
          className="min-w-[160px] flex-1 accent-[var(--accent)] outline-none"
          min={0}
          max={Math.max(0, flow.frames.length - 1)}
          value={frame.index}
          onChange={(e) => {
            setPlaying(false);
            setFrameIdx(Number(e.target.value));
          }}
        />

        <span className="mono text-[12px]" style={{ color: "var(--ink)" }}>
          {fmtMs(frame.tMs)} / {fmtMs(flow.durationMs)}
        </span>
        <span className="mono text-[11px]" style={{ color: "var(--ink-3)" }}>
          frame {frame.index + 1}/{flow.frames.length}
        </span>
      </div>

      {/* Live Frame KPI Strip */}
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-5">
        {[
          { label: "CPU Busy", val: `${Math.round(frame.meanCpuBusy * 100)}%` },
          { label: "Memory Pool", val: fmtBytes(frame.totalMemBytes) },
          { label: "Disk Spill", val: fmtBytes(frame.totalDiskBytes) },
          { label: "S3 Read", val: fmtBytes(frame.totalS3BytesRead) },
          { label: "Peak Edge", val: fmtRate(frame.peakEdgeBytesPerSec) },
        ].map((kpi) => (
          <div
            key={kpi.label}
            className="rounded-md px-3 py-2"
            style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}
          >
            <div className="text-[10.5px] uppercase tracking-wider" style={{ color: "var(--ink-3)" }}>
              {kpi.label}
            </div>
            <div className="mono mt-0.5 text-[14px] font-semibold" style={{ color: "var(--ink)" }}>
              {kpi.val}
            </div>
          </div>
        ))}
      </div>

      {/* Animated Operator Dataflow DAG */}
      <div
        className="overflow-x-auto rounded-md p-2"
        style={{ background: "var(--chart-canvas)", border: "1px solid var(--border-soft)" }}
      >
        <svg
          width={layout.width}
          height={layout.height}
          viewBox={`0 0 ${layout.width} ${layout.height}`}
          className="block"
        >
          {layout.edges.map((edge) => {
            const a = layout.pos.get(edge.from);
            const b = layout.pos.get(edge.to);
            if (!a || !b) return null;
            const x1 = a.x + layout.nodeW;
            const y1 = a.y + layout.nodeH / 2;
            const x2 = b.x;
            const y2 = b.y + layout.nodeH / 2;
            const midX = (x1 + x2) / 2;
            const srcState = frame.operators[edge.from];
            const rate = srcState?.bytesOutPerSec ?? 0;
            const ratio =
              frame.peakEdgeBytesPerSec > 0 ? Math.min(1, rate / frame.peakEdgeBytesPerSec) : 0;
            const strokeW = 1.5 + ratio * 4.5;
            const active = rate > 0;
            return (
              <path
                key={`${edge.from}->${edge.to}`}
                d={`M ${x1} ${y1} C ${midX} ${y1}, ${midX} ${y2}, ${x2} ${y2}`}
                fill="none"
                stroke={active ? "var(--accent)" : "var(--border-soft)"}
                strokeWidth={strokeW}
                strokeOpacity={active ? 0.85 : 0.7}
                strokeDasharray={active ? "6 4" : undefined}
              />
            );
          })}

          {Array.from(layout.pos.values()).map(({ x, y, node }) => {
            const st = frame.operators[node.id];
            const isSel = selectedOp === node.id;
            const progW = Math.round((st?.progress ?? 0) * (layout.nodeW - 4));
            return (
              <g
                key={node.id}
                transform={`translate(${x}, ${y})`}
                className="cursor-pointer"
                onClick={() => onSelectOp(isSel ? null : node.id)}
              >
                <rect
                  width={layout.nodeW}
                  height={layout.nodeH}
                  rx={6}
                  fill="var(--surface)"
                  stroke={
                    isSel
                      ? "var(--accent)"
                      : st?.active
                        ? "var(--ok)"
                        : "var(--border-soft)"
                  }
                  strokeWidth={isSel ? 2 : 1.2}
                />
                {progW > 0 && (
                  <rect
                    x={2}
                    y={layout.nodeH - 5}
                    width={progW}
                    height={3}
                    rx={1.5}
                    fill={st?.active ? "var(--accent)" : "var(--ok)"}
                  />
                )}
                <text
                  x={10}
                  y={20}
                  fill="var(--ink)"
                  fontSize={12}
                  fontWeight={600}
                  fontFamily="var(--font-mono)"
                >
                  {node.kind.slice(0, 20)}
                </text>
                <text
                  x={10}
                  y={36}
                  fill="var(--ink-3)"
                  fontSize={10.5}
                  fontFamily="var(--font-mono)"
                >
                  {node.table ? node.table.slice(0, 22) : node.id}
                </text>
                <text
                  x={10}
                  y={51}
                  fill={st?.active ? "var(--accent)" : "var(--ink-2)"}
                  fontSize={10.5}
                  fontFamily="var(--font-mono)"
                >
                  {fmtNum(st?.rowsOut ?? 0)} rows · {fmtRowsRate(st?.rowsOutPerSec ?? null)}
                </text>
              </g>
            );
          })}
        </svg>
      </div>

      {/* Selected Operator Details */}
      {selectedNode && selectedState && (
        <div
          className="flex flex-wrap items-center justify-between gap-3 rounded-md px-3 py-2 text-[12px]"
          style={{ background: "var(--surface)", border: "1px solid var(--accent)" }}
        >
          <div className="mono font-semibold" style={{ color: "var(--ink)" }}>
            {selectedNode.id} · {selectedNode.label}
          </div>
          <div className="mono flex flex-wrap gap-4" style={{ color: "var(--ink-2)" }}>
            <span>in: {fmtNum(selectedState.rowsIn)} rows ({fmtBytes(selectedState.bytesIn)})</span>
            <span>out: {fmtNum(selectedState.rowsOut)} rows ({fmtBytes(selectedState.bytesOut)})</span>
            <span>rate: {fmtRate(selectedState.bytesOutPerSec)}</span>
            <span>progress: {Math.round(selectedState.progress * 100)}%</span>
          </div>
        </div>
      )}

      {/* Memory Sparkline + Thread CPU Heatmap */}
      <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
        <div
          className="rounded-md p-3"
          style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}
        >
          <div className="mb-2 flex items-center justify-between text-[11.5px]">
            <span className="font-semibold" style={{ color: "var(--ink)" }}>
              Memory Pool Over Time
            </span>
            <span className="mono" style={{ color: "var(--ink-3)" }}>
              peak {fmtBytes(flow.peakMemBytes)}
            </span>
          </div>
          <svg viewBox={`0 0 ${sparkW} ${sparkH}`} className="h-16 w-full">
            <polyline
              fill="none"
              stroke="var(--chart-4)"
              strokeWidth={1.75}
              points={memPoints}
            />
            <line
              x1={playheadX}
              x2={playheadX}
              y1={0}
              y2={sparkH}
              stroke="var(--brand-orange)"
              strokeWidth={1.5}
            />
          </svg>
        </div>

        <div
          className="rounded-md p-3"
          style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}
        >
          <div className="mb-2 flex items-center justify-between text-[11.5px]">
            <span className="font-semibold" style={{ color: "var(--ink)" }}>
              Thread CPU Heatmap
            </span>
            <span className="mono" style={{ color: "var(--ink-3)" }}>
              {flow.threadKeys.length} threads · click cell to scrub
            </span>
          </div>
          {flow.threadKeys.length === 0 ? (
            <div className="py-4 text-[12px]" style={{ color: "var(--ink-3)" }}>
              No per-thread samples recorded in this trace.
            </div>
          ) : (
            <div className="flex max-h-44 flex-col gap-1 overflow-y-auto">
              {flow.threadKeys.slice(0, 24).map((tKey) => {
                const displayThread =
                  flow.workers.length === 1 && tKey.includes(":")
                    ? tKey.slice(tKey.indexOf(":") + 1)
                    : tKey;
                return (
                <div key={tKey} className="flex items-center gap-2">
                  <span
                    className="mono w-36 shrink-0 truncate text-[10.5px]"
                    style={{ color: "var(--ink-2)" }}
                    title={tKey}
                  >
                    {displayThread}
                  </span>
                  <div className="flex flex-1 gap-[1px]">
                    {flow.frames.map((f) => {
                      const th = f.threads.find((t) => `${t.worker}:${t.id}` === tKey);
                      const busy = th?.cpuBusy ?? 0;
                      const matchSel = selectedOp !== null && th?.op === selectedOp;
                      const isCur = f.index === frame.index;
                      return (
                        <button
                          key={f.index}
                          type="button"
                          title={`${tKey} @ ${fmtMs(f.tMs)}: ${Math.round(busy * 100)}%${th?.op ? ` (${th.op})` : ""}`}
                          className="h-3.5 flex-1 border-0 p-0"
                          style={{
                            background:
                              busy <= 0.01
                                ? "var(--vu-off)"
                                : matchSel
                                  ? "var(--accent)"
                                  : `color-mix(in srgb, var(--chart-1) ${Math.round(20 + busy * 80)}%, var(--vu-off))`,
                            outline: isCur ? "1px solid var(--brand-orange)" : undefined,
                          }}
                          onClick={() => {
                            setPlaying(false);
                            setFrameIdx(f.index);
                          }}
                        />
                      );
                    })}
                  </div>
                </div>
                );
              })}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

export function ProfilePlayer({
  initialJob = null,
  initialRawText = null,
  recentJobs = [],
  onLoadJob,
  standalone = false,
}: ProfilePlayerProps) {
  const [profile, setProfile] = useState<ParsedProfile | null>(() => {
    if (initialJob) return fromJobRecord(initialJob, false);
    if (initialRawText) {
      try {
        return parseProfileText(initialRawText);
      } catch {
        return null;
      }
    }
    return null;
  });
  const [compareProfile, setCompareProfile] = useState<ParsedProfile | null>(null);
  const [tab, setTab] = useState<PlayerTab>(() => (profile ? defaultTabFor(profile) : "dag"));
  const [selectedOp, setSelectedOp] = useState<string | null>(null);
  const [dragActive, setDragActive] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  const loadGeneration = useRef(0);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const compareInputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (initialJob) void handlePickJob(initialJob);
    return () => { loadGeneration.current++; };
  }, [initialJob]);

  async function loadProfile(load: () => Promise<ParsedProfile | null> | ParsedProfile | null, asCompare = false) {
    const generation = ++loadGeneration.current;
    setError(null);
    setLoading(true);
    try {
      const parsed = await load();
      if (generation !== loadGeneration.current || !parsed) return;
      if (asCompare) {
        setCompareProfile(parsed);
        setTab("diff");
      } else {
        setProfile(parsed);
        setCompareProfile(null);
        setSelectedOp(null);
        setTab(defaultTabFor(parsed));
      }
    } catch (err) {
      if (generation === loadGeneration.current) {
        setError(err instanceof Error ? err.message : "Failed to load profile");
      }
    } finally {
      if (generation === loadGeneration.current) setLoading(false);
    }
  }

  function handleFile(file: File, asCompare = false) {
    return loadProfile(() => readProfileFile(file), asCompare);
  }

  function handlePickJob(job: JobRecord) {
    return loadProfile(() => onLoadJob ? onLoadJob(job) : fromJobRecord(job, false));
  }

  const diff = useMemo(
    () => (profile && compareProfile ? diffProfiles(profile, compareProfile) : null),
    [profile, compareProfile],
  );

  const availableTabs = useMemo(() => {
    if (!profile) return [] as Array<{ id: PlayerTab; label: string }>;
    const list: Array<{ id: PlayerTab; label: string }> = [];
    if (profile.flow && profile.flow.frames.length > 0) {
      list.push({ id: "flow", label: "Flow Replay" });
    }
    if (profile.profileTree) {
      list.push({ id: "dag", label: "Operators & DAG" });
    }
    if (
      profile.offlineReport &&
      (profile.lanes.length > 0 ||
        profile.memSamples.length > 0 ||
        Boolean(profile.summary?.memory_summary) ||
        (profile.summary?.groups?.length ?? 0) > 0)
    ) {
      list.push({ id: "timeline", label: "Timeline & Memory" });
    }
    if (profile.header.plans || profile.header.query.sql) {
      list.push({ id: "plans", label: "SQL & Plans" });
    }
    if (diff) {
      list.push({ id: "diff", label: "Diff" });
    }
    return list;
  }, [profile, diff]);

  const activeTab = availableTabs.some((t) => t.id === tab)
    ? tab
    : (availableTabs[0]?.id ?? "dag");

  const profiledJobs = useMemo(
    () => recentJobs.filter((j) => Boolean(j.profile)).slice(0, 8),
    [recentJobs],
  );

  return (
    <div
      className={`flex h-full flex-col gap-3 overflow-y-auto ${standalone ? "min-h-screen p-4 sm:p-6" : "p-4"}`}
      style={{ background: "var(--bg)", color: "var(--ink)" }}
      onDragOver={(e) => {
        e.preventDefault();
        setDragActive(true);
      }}
      onDragLeave={() => setDragActive(false)}
      onDrop={(e) => {
        e.preventDefault();
        setDragActive(false);
        const f = e.dataTransfer.files?.[0];
        if (f) void handleFile(f, false);
      }}
    >
      <input
        ref={fileInputRef}
        type="file"
        accept=".jsonl,.gz,.json,.gprof"
        className="hidden"
        onChange={(e) => {
          const f = e.target.files?.[0];
          if (f) void handleFile(f, false);
          e.target.value = "";
        }}
      />
      <input
        ref={compareInputRef}
        type="file"
        accept=".jsonl,.gz,.json,.gprof"
        className="hidden"
        onChange={(e) => {
          const f = e.target.files?.[0];
          if (f) void handleFile(f, true);
          e.target.value = "";
        }}
      />

      {/* Top Player Header */}
      <div
        className="flex flex-wrap items-center justify-between gap-2 rounded-md px-3.5 py-2.5"
        style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}
      >
        <div className="flex flex-wrap items-center gap-2">
          <Activity size={16} style={{ color: "var(--accent)" }} />
          <span className="text-[13.5px] font-semibold">GooseDB Profile Player</span>
          <span
            className="mono rounded px-1.5 py-0.5 text-[10.5px]"
            style={{ background: "var(--surface-subtle)", color: "var(--ink-2)" }}
          >
            {profile ? profile.sourceFormat : "goose-profile-v1"}
          </span>
          {profile?.header.redacted && (
            <span
              className="mono rounded px-1.5 py-0.5 text-[10.5px]"
              style={{ background: "var(--ok-soft)", color: "var(--ok-text)" }}
            >
              Redacted
            </span>
          )}
          {profile?.summary?.compaction && (
            <span
              className="mono rounded px-1.5 py-0.5 text-[10.5px]"
              style={{ background: "var(--warn-soft)", color: "var(--warn-text)" }}
              title={`Compacted to fit ${fmtBytes(profile.summary.compaction.budget_bytes)} budget (${fmtBytes(profile.summary.compaction.original_bytes)} -> ${fmtBytes(profile.summary.compaction.final_bytes)}; dropped ${profile.summary.compaction.dropped_ticks ?? 0} ticks, ${profile.summary.compaction.dropped_mem_samples ?? 0} mem samples, ${profile.summary.compaction.dropped_lane_bars ?? 0} lane bars${profile.summary.compaction.trimmed_sections?.length ? `; trimmed: ${profile.summary.compaction.trimmed_sections.join(", ")}` : ""})`}
            >
              Compacted ({fmtBytes(profile.summary.compaction.original_bytes)} →{" "}
              {fmtBytes(profile.summary.compaction.final_bytes)})
            </span>
          )}
          <span
            className="inline-flex items-center gap-1 text-[11px]"
            style={{ color: "var(--ink-3)" }}
            title="All parsing and rendering runs locally inside your browser; no profile data is uploaded."
          >
            <ShieldCheck size={12} /> Local in browser
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-1.5">
          <button
            type="button"
            className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[12px]"
            onClick={() => fileInputRef.current?.click()}
          >
            <Upload size={12} /> Open file
          </button>
          {profile && (
            <>
              <button
                type="button"
                className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[12px]"
                onClick={() => compareInputRef.current?.click()}
              >
                <GitCompare size={12} /> {compareProfile ? "Change diff" : "Compare…"}
              </button>
              <button
                type="button"
                className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[12px]"
                title="Download normalized goose-profile-v1 NDJSON"
                onClick={() => {
                  const base = profile.header.query.id.replace(/[^A-Za-z0-9_.-]/g, "_") || "query";
                  triggerDownload(`${base}.gprof.jsonl`, serializeToProfileV1Ndjson(profile, false));
                }}
              >
                <Download size={12} /> .gprof.jsonl
              </button>
              {!profile.header.redacted && (
                <button
                  type="button"
                  className="soft-btn !h-7 !px-2 !text-[11.5px]"
                  title="Download redacted goose-profile-v1 without SQL or query plans"
                  onClick={() => {
                    const base = profile.header.query.id.replace(/[^A-Za-z0-9_.-]/g, "_") || "query";
                    triggerDownload(
                      `${base}.redacted.gprof.jsonl`,
                      serializeToProfileV1Ndjson(profile, true),
                    );
                  }}
                >
                  Redacted
                </button>
              )}
              <button
                type="button"
                className="soft-btn !h-7 !px-2 !text-[12px]"
                title="Close current profile"
                onClick={() => {
                  loadGeneration.current++;
                  setLoading(false);
                  setProfile(null);
                  setCompareProfile(null);
                  setError(null);
                }}
              >
                <X size={13} />
              </button>
            </>
          )}
        </div>
      </div>

      {error && (
        <div
          className="rounded-md px-3 py-2 text-[12px]"
          style={{ background: "var(--err-soft)", color: "var(--err-text)" }}
        >
          {error}
        </div>
      )}

      {/* Empty Drop-Zone & Quick Job Picker */}
      {!profile ? (
        <div className="flex flex-1 flex-col items-center justify-center gap-5 py-10">
          <div
            className="flex w-full max-w-[640px] flex-col items-center gap-3 rounded-lg border-2 border-dashed p-10 text-center transition-colors"
            style={{
              borderColor: dragActive ? "var(--accent)" : "var(--border-soft)",
              background: dragActive ? "var(--accent-soft)" : "var(--surface)",
            }}
          >
            <Layers size={28} style={{ color: "var(--accent)" }} />
            <div className="text-[15px] font-semibold">
              {loading ? "Loading profile…" : "Drop a GooseDB profile file here"}
            </div>
            <div className="max-w-[460px] text-[12.5px]" style={{ color: "var(--ink-2)" }}>
              Supports <code className="mono">goose-profile-v1</code> (<code>.gprof.jsonl</code> /{" "}
              <code>.gprof.jsonl.gz</code>), legacy <code className="mono">goose-flow-v0</code>{" "}
              traces, and <code className="mono">goose perf</code> JSON captures. Parsed locally in
              your browser.
            </div>
            <button
              type="button"
              className="soft-btn soft-btn-outlined mt-1 !h-8 !px-3.5 !text-[12.5px]"
              onClick={() => fileInputRef.current?.click()}
            >
              <Upload size={13} /> Choose profile file
            </button>
          </div>

          {profiledJobs.length > 0 && (
            <div className="w-full max-w-[640px]">
              <div
                className="mb-2 text-[11px] font-semibold uppercase tracking-wider"
                style={{ color: "var(--ink-3)" }}
              >
                Recent jobs in this session
              </div>
              <div
                className="divide-y rounded-md"
                style={{
                  background: "var(--surface)",
                  border: "1px solid var(--border-soft)",
                  borderColor: "var(--border-soft)",
                }}
              >
                {profiledJobs.map((job) => (
                  <button
                    key={job.job_id}
                    type="button"
                    className="flex w-full items-center justify-between gap-3 px-3 py-2 text-left text-[12px] hover:opacity-90"
                    style={{ background: "transparent", color: "var(--ink)" }}
                    onClick={() => void handlePickJob(job)}
                  >
                    <span className="mono truncate">{job.sql.replace(/\s+/g, " ").slice(0, 72)}</span>
                    <span className="mono shrink-0 text-[11px]" style={{ color: "var(--ink-3)" }}>
                      {fmtMs(job.wall_ms)} · {job.job_id.slice(0, 12)}
                    </span>
                  </button>
                ))}
              </div>
            </div>
          )}
        </div>
      ) : (
        <>
          {/* Loaded Profile Metadata & Capability Tabs */}
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="mono flex flex-wrap items-center gap-3 text-[12px]" style={{ color: "var(--ink-2)" }}>
              <span className="font-semibold" style={{ color: "var(--ink)" }}>
                {profile.header.query.id}
              </span>
              <span>wall: {fmtMs(profile.summary?.wall_ms ?? profile.flow?.durationMs ?? 0)}</span>
              {profile.header.query.routing_mode && <span>{profile.header.query.routing_mode}</span>}
              <span>{profile.header.nodes.length} operators</span>
              {profile.flow && <span>{profile.flow.frames.length} flow frames</span>}
              {profile.header.capabilities.length > 0 && (
                <span style={{ color: "var(--ink-3)" }}>
                  [{profile.header.capabilities.join(", ")}]
                </span>
              )}
            </div>

            <div className="flex flex-wrap items-center gap-1">
              {availableTabs.map((t) => (
                <button
                  key={t.id}
                  type="button"
                  className="rounded px-2.5 py-1 text-[12px] font-medium"
                  style={
                    activeTab === t.id
                      ? { background: "var(--accent)", color: "var(--accent-ink)" }
                      : { background: "var(--surface)", color: "var(--ink-2)", border: "1px solid var(--border-soft)" }
                  }
                  onClick={() => setTab(t.id)}
                >
                  {t.label}
                </button>
              ))}
            </div>
          </div>

          {/* Active Panel */}
          {activeTab === "flow" && profile.flow && (
            <FlowReplayView
              nodes={profile.header.nodes}
              flow={profile.flow}
              selectedOp={selectedOp}
              onSelectOp={setSelectedOp}
            />
          )}

          {activeTab === "dag" && profile.profileTree && (
            <div
              className="min-h-[540px] flex-1 overflow-hidden rounded-md"
              style={{ border: "1px solid var(--border-soft)", background: "var(--surface)" }}
            >
              <ProfileDag profile={profile.profileTree} />
            </div>
          )}

          {activeTab === "timeline" && profile.offlineReport && (
            <div
              className="rounded-md p-3"
              style={{ border: "1px solid var(--border-soft)", background: "var(--surface)" }}
            >
              <OfflineProfile report={profile.offlineReport} />
            </div>
          )}

          {activeTab === "plans" && (
            <div className="flex flex-col gap-3">
              {profile.header.query.sql && (
                <div
                  className="rounded-md p-3"
                  style={{ border: "1px solid var(--border-soft)", background: "var(--surface)" }}
                >
                  <div className="mb-1.5 flex items-center gap-1.5 text-[11.5px] font-semibold">
                    <FileCode2 size={13} /> SQL
                  </div>
                  <HighlightedSql sql={profile.header.query.sql} />
                </div>
              )}
              {profile.header.plans && (
                <div
                  className="rounded-md p-3"
                  style={{ border: "1px solid var(--border-soft)", background: "var(--surface)" }}
                >
                  <PlansTabs
                    logical={profile.header.plans.logical ?? null}
                    optimized={profile.header.plans.optimized ?? null}
                    physical={profile.header.plans.physical ?? null}
                  />
                </div>
              )}
              {profile.header.plans?.rbo_trace && profile.header.plans.rbo_trace.length > 0 && (
                <div
                  className="rounded-md p-3"
                  style={{ border: "1px solid var(--border-soft)", background: "var(--surface)" }}
                >
                  <RboTraceView trace={profile.header.plans.rbo_trace} />
                </div>
              )}
            </div>
          )}

          {activeTab === "diff" && diff && compareProfile && (
            <div
              className="flex flex-col gap-3 rounded-md p-3"
              style={{ border: "1px solid var(--border-soft)", background: "var(--surface)" }}
            >
              <div className="flex flex-wrap items-center justify-between gap-2 text-[12.5px]">
                <div className="mono">
                  <strong>Base:</strong> {profile.header.query.id} ({fmtMs(diff.baseWallMs)})
                  {"  vs  "}
                  <strong>Candidate:</strong> {compareProfile.header.query.id} (
                  {fmtMs(diff.candWallMs)})
                </div>
                <div
                  className="mono font-semibold"
                  style={{ color: diff.deltaWallMs <= 0 ? "var(--ok-text)" : "var(--err-text)" }}
                >
                  {diff.deltaWallMs <= 0 ? "" : "+"}
                  {fmtMs(diff.deltaWallMs)}
                  {diff.speedup !== null ? ` (${diff.speedup.toFixed(2)}×)` : ""}
                </div>
              </div>
              <div className="overflow-x-auto">
                <table className="goose-table mono">
                  <thead>
                    <tr>
                      <th>Operator</th>
                      <th className="num">Base ms</th>
                      <th className="num">Cand ms</th>
                      <th className="num">Δ ms</th>
                      <th className="num">Rows out</th>
                      <th className="num">Scanned</th>
                      <th className="num">Spill</th>
                    </tr>
                  </thead>
                  <tbody>
                    {diff.operators.map((row) => (
                      <tr key={row.id}>
                        <td title={row.label}>
                          {row.id} · {row.kind}
                        </td>
                        <td className="num">{row.baseWallMs.toFixed(2)}</td>
                        <td className="num">{row.candWallMs.toFixed(2)}</td>
                        <td
                          className="num"
                          style={{
                            color:
                              Math.abs(row.deltaWallMs) < 0.05
                                ? "var(--ink-3)"
                                : row.deltaWallMs < 0
                                  ? "var(--ok-text)"
                                  : "var(--err-text)",
                          }}
                        >
                          {row.deltaWallMs > 0 ? "+" : ""}
                          {row.deltaWallMs.toFixed(2)}
                        </td>
                        <td className="num">
                          {fmtNum(row.baseRowsOut)} → {fmtNum(row.candRowsOut)}
                        </td>
                        <td className="num">
                          {fmtBytes(row.baseBytesScanned)} → {fmtBytes(row.candBytesScanned)}
                        </td>
                        <td className="num">
                          {fmtBytes(row.baseSpilledBytes)} → {fmtBytes(row.candSpilledBytes)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}
        </>
      )}
    </div>
  );
}
