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

import type { OfflineReport } from "../components/OfflineProfile";
import type {
  JobRecord,
  MetricsDto,
  ProfileNodeDto,
  QueryTimingDto,
  RboTraceDto,
  ShuffleProfileDto,
  StageMemoryDto,
} from "../types";

export const PROFILE_V1_FORMAT = "goose-profile-v1";
export const PROFILE_V1_SCHEMA_VERSION = 1;
export const MAX_CLIENT_PROFILE_BYTES = 64 * 1024 * 1024;

export interface ProfileCompaction {
  budget_bytes: number;
  original_bytes: number;
  final_bytes: number;
  dropped_ticks?: number;
  dropped_mem_samples?: number;
  dropped_lane_bars?: number;
  trimmed_sections?: string[];
}

export type ProfileCapability =
  | "dag"
  | "flow"
  | "timeline"
  | "memory"
  | "shuffle"
  | "critical_path"
  | "plans";

export interface ProfileQueryMeta {
  id: string;
  hash: string;
  sql?: string | null;
  routing_mode?: string | null;
  started_at_ms?: number | null;
  engine_version?: string | null;
  build_commit?: string | null;
  sample_ms?: number | null;
  workers?: string[];
}

export interface ProfilePlans {
  logical?: string | null;
  optimized?: string | null;
  physical?: string | null;
  rbo_trace?: RboTraceDto[];
}

export interface ProfilePlanNode {
  id: string;
  parent_id?: string | null;
  children: string[];
  kind: string;
  label: string;
  table?: string | null;
  pipeline?: number | null;
  stage_id?: number | null;
  local_operator_ids?: string[];
}

export interface ProfileHeader {
  format: string;
  schema_version: number;
  capabilities: string[];
  redacted: boolean;
  synthetic?: boolean;
  query: ProfileQueryMeta;
  nodes: ProfilePlanNode[];
  plans?: ProfilePlans | null;
}

export interface ProfileThreadSample {
  id: string;
  cpu_busy: number;
  op?: string | null;
}

/** Compact tuple: `[node_id, rows_in, rows_out, bytes_in, bytes_out]`. */
export type ProfileTickOp = [string, number, number, number, number];

export interface ProfileTick {
  t_ms: number;
  worker: string;
  ops: ProfileTickOp[];
  mem_bytes: number;
  disk_bytes: number;
  s3_bytes_read: number;
  prefetch_bytes?: number | null;
  cpu_busy: number;
  threads?: ProfileThreadSample[];
}

export interface ProfileMemSample {
  t_ms: number;
  worker?: string | null;
  rss_bytes?: number | null;
  allocated_bytes?: number | null;
  active_bytes?: number | null;
  resident_bytes?: number | null;
  retained_bytes?: number | null;
  mapped_bytes?: number | null;
  top_ops?: string[];
}

export interface ProfileLanes {
  title: string;
  unit: string;
  extent: number;
  window_us?: number | null;
  lanes: OfflineReport["charts"][number]["lanes"];
}

export interface ProfileOperatorMetrics extends MetricsDto {
  exclusive_cpu_ns?: number | null;
}

export interface ProfileSummary {
  status: string;
  wall_ms: number;
  error?: string | null;
  query_timing_ns?: QueryTimingDto | null;
  operators: Record<string, ProfileOperatorMetrics>;
  shuffle?: ShuffleProfileDto | null;
  stage_memory?: StageMemoryDto[];
  omitted_stage_memory_count?: number;
  memory_summary?: Record<string, unknown> | null;
  groups?: OfflineReport["groups"];
  driver_intervals?: OfflineReport["driver_intervals"];
  dropped_intervals?: number;
  window_us?: number | null;
  compaction?: ProfileCompaction | null;
}

export type SourceProfileFormat =
  | "goose-profile-v1"
  | "goose-flow-v0"
  | "legacy-offline-report"
  | "legacy-profile-json"
  | "job-record";

export interface ParsedProfile {
  sourceFormat: SourceProfileFormat;
  fileName?: string;
  header: ProfileHeader;
  ticks: ProfileTick[];
  memSamples: ProfileMemSample[];
  lanes: ProfileLanes[];
  summary: ProfileSummary | null;
  profileTree: ProfileNodeDto | null;
  offlineReport: OfflineReport | null;
  flow: FlowTimeline | null;
}

export interface FlowOperatorFrameState {
  id: string;
  rowsIn: number;
  rowsOut: number;
  bytesIn: number;
  bytesOut: number;
  rowsInPerSec: number | null;
  rowsOutPerSec: number | null;
  bytesOutPerSec: number | null;
  progress: number;
  active: boolean;
}

export interface FlowFrame {
  tMs: number;
  index: number;
  afterGap: boolean;
  totalMemBytes: number;
  totalDiskBytes: number;
  totalS3BytesRead: number;
  totalPrefetchBytes: number;
  meanCpuBusy: number;
  peakEdgeBytesPerSec: number;
  operators: Record<string, FlowOperatorFrameState>;
  threads: Array<{ worker: string; id: string; cpuBusy: number; op: string | null }>;
}

export interface FlowTimeline {
  sampleMs: number;
  durationMs: number;
  workers: string[];
  threadKeys: string[];
  frames: FlowFrame[];
  peakMemBytes: number;
  peakDiskBytes: number;
  peakS3BytesRead: number;
  finalByOp: Record<string, { rowsIn: number; rowsOut: number; bytesIn: number; bytesOut: number }>;
}

export interface OperatorDiffRow {
  id: string;
  kind: string;
  label: string;
  baseWallMs: number;
  candWallMs: number;
  deltaWallMs: number;
  ratioWall: number | null;
  baseRowsOut: number;
  candRowsOut: number;
  baseBytesScanned: number;
  candBytesScanned: number;
  baseSpilledBytes: number;
  candSpilledBytes: number;
}

export interface ProfileDiff {
  baseWallMs: number;
  candWallMs: number;
  deltaWallMs: number;
  speedup: number | null;
  operators: OperatorDiffRow[];
}

export function hashQueryText(text: string): string {
  let hash = 0xcbf29ce484222325n;
  const mask = 0xffffffffffffffffn;
  const prime = 0x00000100000001b3n;
  const bytes = new TextEncoder().encode(text);
  for (const b of bytes) {
    hash ^= BigInt(b);
    hash = (hash * prime) & mask;
  }
  return hash.toString(16).padStart(16, "0");
}

export function operatorKind(operator: string): string {
  const trimmed = operator.trim();
  const match = /^[A-Za-z0-9_]+/.exec(trimmed);
  return match ? match[0] : "Operator";
}

function defaultMetrics(): ProfileOperatorMetrics {
  return {
    wall_time_ms: 0,
    rows_in: 0,
    rows_out: 0,
    batches_in: 0,
    batches_out: 0,
    morsels_processed: 0,
    bytes_scanned: 0,
    pruned_row_groups: 0,
    pruned_files: 0,
  };
}

export function flattenProfileTree(
  root: ProfileNodeDto,
  redacted = false,
): { nodes: ProfilePlanNode[]; operators: Record<string, ProfileOperatorMetrics> } {
  const nodes: ProfilePlanNode[] = [];
  const operators: Record<string, ProfileOperatorMetrics> = {};
  let nextId = 0;

  function visit(node: ProfileNodeDto, parentId: string | null): string {
    const id = `op_${nextId++}`;
    const kind = operatorKind(node.operator);
    const label = redacted ? kind : node.operator;
    const entry: ProfilePlanNode = {
      id,
      parent_id: parentId,
      children: [],
      kind,
      label,
      local_operator_ids: node.local_operator_ids ?? [],
    };
    nodes.push(entry);
    operators[id] = { ...node.metrics };
    for (const child of node.children ?? []) {
      entry.children.push(visit(child, id));
    }
    return id;
  }

  visit(root, null);
  return { nodes, operators };
}

export function reconstructProfileTree(
  nodes: ProfilePlanNode[],
  summary: ProfileSummary | null,
): ProfileNodeDto | null {
  if (nodes.length === 0) return null;
  const byId = new Map<string, ProfilePlanNode>();
  for (const n of nodes) byId.set(n.id, n);
  const childIds = new Set<string>();
  for (const n of nodes) {
    for (const c of n.children ?? []) childIds.add(c);
  }
  const root = nodes.find((n) => !n.parent_id && !childIds.has(n.id)) ?? nodes[0];

  function build(node: ProfilePlanNode, isRoot: boolean, depth: number): ProfileNodeDto {
    const metrics = summary?.operators?.[node.id] ?? defaultMetrics();
    const children =
      depth < 256
        ? (node.children ?? [])
            .map((cid) => byId.get(cid))
            .filter((c): c is ProfilePlanNode => Boolean(c))
            .map((c) => build(c, false, depth + 1))
        : [];
    return {
      operator: node.label || node.kind,
      metrics,
      children,
      local_operator_ids: node.local_operator_ids ?? [],
      ...(isRoot && summary?.query_timing_ns ? { query_timing_ns: summary.query_timing_ns } : {}),
      ...(isRoot && summary?.stage_memory?.length ? { stage_memory: summary.stage_memory } : {}),
      ...(isRoot && summary?.omitted_stage_memory_count
        ? { omitted_stage_memory_count: summary.omitted_stage_memory_count }
        : {}),
      ...(isRoot && summary?.shuffle ? { shuffle: summary.shuffle } : {}),
    };
  }

  return build(root, true, 0);
}

function computeCapabilities(
  header: ProfileHeader,
  ticks: ProfileTick[],
  memSamples: ProfileMemSample[],
  lanes: ProfileLanes[],
  summary: ProfileSummary | null,
): string[] {
  const caps: string[] = [];
  if (header.nodes.length > 0) caps.push("dag");
  if (ticks.length > 0) caps.push("flow");
  if (lanes.length > 0 || (summary?.groups?.length ?? 0) > 0) caps.push("timeline");
  if (memSamples.length > 0 || summary?.memory_summary) caps.push("memory");
  if (summary?.shuffle) {
    caps.push("shuffle");
    if (summary.shuffle.critical_path) caps.push("critical_path");
  }
  if (
    header.plans &&
    (header.plans.logical ||
      header.plans.optimized ||
      header.plans.physical ||
      (header.plans.rbo_trace && header.plans.rbo_trace.length > 0))
  ) {
    caps.push("plans");
  }
  return caps;
}

export function buildFlowTimeline(
  nodes: ProfilePlanNode[],
  ticks: ProfileTick[],
  sampleMsHint?: number | null,
): FlowTimeline | null {
  if (ticks.length === 0) return null;

  const sorted = [...ticks].sort((a, b) => a.t_ms - b.t_ms || a.worker.localeCompare(b.worker));
  const workersSet = new Set<string>();
  const threadSet = new Set<string>();
  const times: number[] = [];
  const byTime = new Map<number, ProfileTick[]>();

  for (const tick of sorted) {
    workersSet.add(tick.worker);
    for (const th of tick.threads ?? []) {
      threadSet.add(`${tick.worker}:${th.id}`);
    }
    let list = byTime.get(tick.t_ms);
    if (!list) {
      list = [];
      byTime.set(tick.t_ms, list);
      times.push(tick.t_ms);
    }
    list.push(tick);
  }
  times.sort((a, b) => a - b);

  const workers = Array.from(workersSet).sort();
  const threadKeys = Array.from(threadSet).sort();
  const sampleMs =
    sampleMsHint && sampleMsHint > 0
      ? sampleMsHint
      : times.length >= 2
        ? Math.max(1, Math.round(times[1] - times[0]))
        : 20;

  // Compute final totals per operator across workers (latest sample per worker).
  const latestOpByWorker = new Map<string, Map<string, [number, number, number, number]>>();
  for (const tick of sorted) {
    let wMap = latestOpByWorker.get(tick.worker);
    if (!wMap) {
      wMap = new Map();
      latestOpByWorker.set(tick.worker, wMap);
    }
    for (const [opId, rIn, rOut, bIn, bOut] of tick.ops) {
      wMap.set(opId, [rIn, rOut, bIn, bOut]);
    }
  }
  const finalByOp: FlowTimeline["finalByOp"] = {};
  for (const n of nodes) {
    finalByOp[n.id] = { rowsIn: 0, rowsOut: 0, bytesIn: 0, bytesOut: 0 };
  }
  for (const wMap of latestOpByWorker.values()) {
    for (const [opId, [rIn, rOut, bIn, bOut]] of wMap.entries()) {
      const acc = finalByOp[opId] ?? (finalByOp[opId] = { rowsIn: 0, rowsOut: 0, bytesIn: 0, bytesOut: 0 });
      acc.rowsIn += rIn;
      acc.rowsOut += rOut;
      acc.bytesIn += bIn;
      acc.bytesOut += bOut;
    }
  }

  // Forward pass over timestamps to build indexed frames.
  const curByWorker = new Map<string, ProfileTick>();
  const curOpsByWorker = new Map<string, Map<string, [number, number, number, number]>>();
  const prevTotalsByOp = new Map<string, { rIn: number; rOut: number; bOut: number }>();
  let prevTimeMs: number | null = null;
  let peakMemBytes = 0;
  let peakDiskBytes = 0;
  let peakS3BytesRead = 0;

  const frames: FlowFrame[] = [];
  for (let i = 0; i < times.length; i++) {
    const tMs = times[i];
    const dtMs = prevTimeMs === null ? null : tMs - prevTimeMs;
    const afterGap = dtMs !== null && dtMs > sampleMs * 1.5;

    for (const tick of byTime.get(tMs) ?? []) {
      curByWorker.set(tick.worker, tick);
      let wMap = curOpsByWorker.get(tick.worker);
      if (!wMap) {
        wMap = new Map();
        curOpsByWorker.set(tick.worker, wMap);
      }
      for (const [opId, rIn, rOut, bIn, bOut] of tick.ops) {
        wMap.set(opId, [rIn, rOut, bIn, bOut]);
      }
    }

    let totalMemBytes = 0;
    let totalDiskBytes = 0;
    let totalS3BytesRead = 0;
    let totalPrefetchBytes = 0;
    let cpuSum = 0;
    let cpuCount = 0;
    const threads: FlowFrame["threads"] = [];

    for (const [worker, tick] of curByWorker.entries()) {
      totalMemBytes += tick.mem_bytes || 0;
      totalDiskBytes += tick.disk_bytes || 0;
      totalS3BytesRead += tick.s3_bytes_read || 0;
      totalPrefetchBytes += tick.prefetch_bytes || 0;
      if (Number.isFinite(tick.cpu_busy)) {
        cpuSum += tick.cpu_busy;
        cpuCount += 1;
      }
      for (const th of tick.threads ?? []) {
        threads.push({ worker, id: th.id, cpuBusy: th.cpu_busy, op: th.op ?? null });
      }
    }
    peakMemBytes = Math.max(peakMemBytes, totalMemBytes);
    peakDiskBytes = Math.max(peakDiskBytes, totalDiskBytes);
    peakS3BytesRead = Math.max(peakS3BytesRead, totalS3BytesRead);

    const operators: Record<string, FlowOperatorFrameState> = {};
    let peakEdgeBytesPerSec = 0;
    const opIds = new Set<string>([...nodes.map((n) => n.id), ...Object.keys(finalByOp)]);
    for (const opId of opIds) {
      let rowsIn = 0;
      let rowsOut = 0;
      let bytesIn = 0;
      let bytesOut = 0;
      for (const wMap of curOpsByWorker.values()) {
        const tuple = wMap.get(opId);
        if (tuple) {
          rowsIn += tuple[0];
          rowsOut += tuple[1];
          bytesIn += tuple[2];
          bytesOut += tuple[3];
        }
      }
      const prev = prevTotalsByOp.get(opId);
      const canRate = dtMs !== null && dtMs > 0 && !afterGap && prev !== undefined;
      const rowsInPerSec = canRate ? Math.max(0, ((rowsIn - prev.rIn) * 1000) / dtMs) : null;
      const rowsOutPerSec = canRate ? Math.max(0, ((rowsOut - prev.rOut) * 1000) / dtMs) : null;
      const bytesOutPerSec = canRate ? Math.max(0, ((bytesOut - prev.bOut) * 1000) / dtMs) : null;
      if (bytesOutPerSec !== null && bytesOutPerSec > peakEdgeBytesPerSec) {
        peakEdgeBytesPerSec = bytesOutPerSec;
      }
      prevTotalsByOp.set(opId, { rIn: rowsIn, rOut: rowsOut, bOut: bytesOut });

      const fin = finalByOp[opId];
      const progress =
        fin && fin.rowsOut > 0
          ? Math.min(1, rowsOut / fin.rowsOut)
          : fin && fin.rowsIn > 0
            ? Math.min(1, rowsIn / fin.rowsIn)
            : 0;
      operators[opId] = {
        id: opId,
        rowsIn,
        rowsOut,
        bytesIn,
        bytesOut,
        rowsInPerSec,
        rowsOutPerSec,
        bytesOutPerSec,
        progress,
        active: (rowsOutPerSec ?? 0) > 0 || (rowsInPerSec ?? 0) > 0,
      };
    }

    frames.push({
      tMs,
      index: i,
      afterGap,
      totalMemBytes,
      totalDiskBytes,
      totalS3BytesRead,
      totalPrefetchBytes,
      meanCpuBusy: cpuCount > 0 ? cpuSum / cpuCount : 0,
      peakEdgeBytesPerSec,
      operators,
      threads,
    });
    prevTimeMs = tMs;
  }

  return {
    sampleMs,
    durationMs: times.length > 0 ? times[times.length - 1] : 0,
    workers,
    threadKeys,
    frames,
    peakMemBytes,
    peakDiskBytes,
    peakS3BytesRead,
    finalByOp,
  };
}

function buildOfflineReport(
  header: ProfileHeader,
  memSamples: ProfileMemSample[],
  lanes: ProfileLanes[],
  summary: ProfileSummary | null,
  profileTree: ProfileNodeDto | null,
): OfflineReport | null {
  const hasOfflinePieces =
    lanes.length > 0 ||
    memSamples.length > 0 ||
    Boolean(summary?.memory_summary) ||
    (summary?.groups?.length ?? 0) > 0 ||
    (summary?.driver_intervals?.length ?? 0) > 0;
  if (!hasOfflinePieces && !profileTree) return null;

  let memory: OfflineReport["memory"] | undefined;
  if (summary?.memory_summary || memSamples.length > 0) {
    const base = (summary?.memory_summary ?? {}) as Record<string, unknown>;
    memory = {
      interval_ms: typeof base.interval_ms === "number" ? base.interval_ms : 15,
      extent_us:
        typeof base.extent_us === "number"
          ? base.extent_us
          : Math.max((summary?.wall_ms ?? 0) * 1000, ...memSamples.map((m) => m.t_ms * 1000), 1),
      vm_hwm_bytes: typeof base.vm_hwm_bytes === "number" ? base.vm_hwm_bytes : undefined,
      sampled_peak_rss_bytes:
        typeof base.sampled_peak_rss_bytes === "number" ? base.sampled_peak_rss_bytes : undefined,
      vm_hwm_gap_pct: typeof base.vm_hwm_gap_pct === "number" ? base.vm_hwm_gap_pct : undefined,
      between_samples_warning: Boolean(base.between_samples_warning),
      heap_dump: base.heap_dump as OfflineReport["memory"] extends { heap_dump?: infer H } ? H : undefined,
      peak_rss: base.peak_rss as NonNullable<OfflineReport["memory"]>["peak_rss"],
      peak_allocated: base.peak_allocated as NonNullable<OfflineReport["memory"]>["peak_allocated"],
      peak_resident: base.peak_resident as NonNullable<OfflineReport["memory"]>["peak_resident"],
      samples: memSamples.map((m) => ({
        t_us: m.t_ms * 1000,
        rss_bytes: m.rss_bytes ?? undefined,
        allocated_bytes: m.allocated_bytes ?? undefined,
        active_bytes: m.active_bytes ?? undefined,
        resident_bytes: m.resident_bytes ?? undefined,
        retained_bytes: m.retained_bytes ?? undefined,
        mapped_bytes: m.mapped_bytes ?? undefined,
        top_ops: m.top_ops,
      })),
    };
  }

  return {
    query_id: header.query.id,
    sql: header.query.sql ?? null,
    groups: summary?.groups ?? [],
    driver_intervals: summary?.driver_intervals ?? [],
    window_us: summary?.window_us ?? lanes[0]?.window_us ?? 0,
    wall_ms: summary?.wall_ms ?? 0,
    profile: profileTree,
    charts: lanes.map((l) => ({
      title: l.title,
      unit: l.unit,
      extent: l.extent,
      lanes: l.lanes,
    })),
    memory,
    dropped_intervals: summary?.dropped_intervals ?? 0,
  };
}

function finalizeParsed(
  sourceFormat: SourceProfileFormat,
  header: ProfileHeader,
  ticks: ProfileTick[],
  memSamples: ProfileMemSample[],
  lanes: ProfileLanes[],
  summary: ProfileSummary | null,
  fileName?: string,
): ParsedProfile {
  header.capabilities = computeCapabilities(header, ticks, memSamples, lanes, summary);
  const profileTree = reconstructProfileTree(header.nodes, summary);
  const offlineReport = buildOfflineReport(header, memSamples, lanes, summary, profileTree);
  const flow = buildFlowTimeline(header.nodes, ticks, header.query.sample_ms);
  return {
    sourceFormat,
    fileName,
    header,
    ticks,
    memSamples,
    lanes,
    summary,
    profileTree,
    offlineReport,
    flow,
  };
}

function parseProfileV1Lines(lines: string[], fileName?: string): ParsedProfile {
  const first = JSON.parse(lines[0]) as ProfileHeader & { t?: string };
  if (first.format !== PROFILE_V1_FORMAT) {
    throw new Error(`Unsupported profile format "${first.format}" (expected "${PROFILE_V1_FORMAT}")`);
  }
  if (first.schema_version !== PROFILE_V1_SCHEMA_VERSION) {
    throw new Error(
      `Unsupported schema_version ${first.schema_version} (expected ${PROFILE_V1_SCHEMA_VERSION})`,
    );
  }
  const header: ProfileHeader = {
    format: first.format,
    schema_version: first.schema_version,
    capabilities: Array.isArray(first.capabilities) ? first.capabilities : [],
    redacted: Boolean(first.redacted),
    synthetic: Boolean(first.synthetic),
    query: first.query ?? { id: "unknown", hash: "0000000000000000" },
    nodes: Array.isArray(first.nodes) ? first.nodes : [],
    plans: first.plans ?? null,
  };
  const ticks: ProfileTick[] = [];
  const memSamples: ProfileMemSample[] = [];
  const lanes: ProfileLanes[] = [];
  let summary: ProfileSummary | null = null;

  for (let i = 1; i < lines.length; i++) {
    const rec = JSON.parse(lines[i]) as Record<string, unknown>;
    switch (rec.t) {
      case "tick":
        ticks.push(rec as unknown as ProfileTick);
        break;
      case "mem":
        memSamples.push(rec as unknown as ProfileMemSample);
        break;
      case "lanes":
        lanes.push(rec as unknown as ProfileLanes);
        break;
      case "summary":
        summary = rec as unknown as ProfileSummary;
        break;
      default:
        // Forward-compatibility: ignore unknown future record kinds.
        break;
    }
  }
  return finalizeParsed("goose-profile-v1", header, ticks, memSamples, lanes, summary, fileName);
}

function parseLegacyFlowV0Lines(lines: string[], fileName?: string): ParsedProfile {
  const rawHeader = JSON.parse(lines[0]) as {
    format?: string;
    synthetic?: boolean;
    query?: string;
    query_hash?: string;
    commit?: string;
    sample_ms?: number;
    workers?: string[];
    plan?: Array<{ id: string; kind: string; table?: string; pipeline?: number; children?: string[] }>;
  };
  const plan = Array.isArray(rawHeader.plan) ? rawHeader.plan : [];
  const parentOf = new Map<string, string>();
  for (const p of plan) {
    for (const c of p.children ?? []) parentOf.set(c, p.id);
  }
  const nodes: ProfilePlanNode[] = plan.map((p) => ({
    id: p.id,
    parent_id: parentOf.get(p.id) ?? null,
    children: p.children ?? [],
    kind: p.kind,
    label: p.table ? `${p.kind} (${p.table})` : p.kind,
    table: p.table ?? null,
    pipeline: p.pipeline ?? null,
    local_operator_ids: [],
  }));

  // Group legacy per-operator + worker rows into batched ProfileTicks keyed by (t_ms, worker).
  const tickMap = new Map<string, ProfileTick>();
  const getTick = (tMs: number, worker: string): ProfileTick => {
    const key = `${tMs}::${worker}`;
    let existing = tickMap.get(key);
    if (!existing) {
      existing = {
        t_ms: tMs,
        worker,
        ops: [],
        mem_bytes: 0,
        disk_bytes: 0,
        s3_bytes_read: 0,
        cpu_busy: 0,
        threads: [],
      };
      tickMap.set(key, existing);
    }
    return existing;
  };

  let maxTMs = 0;
  for (let i = 1; i < lines.length; i++) {
    const row = JSON.parse(lines[i]) as Record<string, unknown>;
    const tMs = typeof row.t_ms === "number" ? row.t_ms : 0;
    const worker = typeof row.worker === "string" ? row.worker : "w0";
    if (tMs > maxTMs) maxTMs = tMs;
    const tick = getTick(tMs, worker);
    if (typeof row.op === "string" && row.op.length > 0) {
      tick.ops.push([
        row.op,
        Number(row.rows_in ?? 0),
        Number(row.rows_out ?? 0),
        Number(row.bytes_in ?? 0),
        Number(row.bytes_out ?? 0),
      ]);
    } else if (row.op === null) {
      tick.mem_bytes = Number(row.mem_bytes ?? 0);
      tick.disk_bytes = Number(row.disk_bytes ?? 0);
      tick.s3_bytes_read = Number(row.s3_bytes_read ?? 0);
      if (typeof row.prefetch_bytes === "number") tick.prefetch_bytes = row.prefetch_bytes;
      tick.cpu_busy = Number(row.cpu_busy ?? 0);
      if (Array.isArray(row.threads)) {
        tick.threads = row.threads as ProfileThreadSample[];
      }
    }
  }

  const ticks = Array.from(tickMap.values()).sort(
    (a, b) => a.t_ms - b.t_ms || a.worker.localeCompare(b.worker),
  );
  const queryId = rawHeader.query || rawHeader.query_hash || fileName || "flow-trace";
  const header: ProfileHeader = {
    format: PROFILE_V1_FORMAT,
    schema_version: PROFILE_V1_SCHEMA_VERSION,
    capabilities: [],
    redacted: true,
    synthetic: Boolean(rawHeader.synthetic),
    query: {
      id: queryId,
      hash: rawHeader.query_hash || hashQueryText(queryId),
      sql: null,
      routing_mode: (rawHeader.workers?.length ?? 0) > 1 ? "distributed" : "local",
      build_commit: rawHeader.commit ?? null,
      sample_ms: rawHeader.sample_ms ?? 20,
      workers: rawHeader.workers ?? [],
    },
    nodes,
    plans: null,
  };

  // Synthesize terminal operator totals so DAG & Diff views also work on flow-v0 traces.
  const operators: Record<string, ProfileOperatorMetrics> = {};
  const timeline = buildFlowTimeline(nodes, ticks, header.query.sample_ms);
  if (timeline) {
    for (const [opId, fin] of Object.entries(timeline.finalByOp)) {
      operators[opId] = {
        ...defaultMetrics(),
        rows_in: fin.rowsIn,
        rows_out: fin.rowsOut,
        bytes_scanned: fin.bytesIn,
      };
    }
  }

  const summary: ProfileSummary = {
    status: "succeeded",
    wall_ms: maxTMs,
    operators,
  };
  return finalizeParsed("goose-flow-v0", header, ticks, [], [], summary, fileName);
}

export function fromOfflineReport(report: OfflineReport, fileName?: string): ParsedProfile {
  const flat = report.profile
    ? flattenProfileTree(report.profile, false)
    : { nodes: [] as ProfilePlanNode[], operators: {} as Record<string, ProfileOperatorMetrics> };
  const memSamples: ProfileMemSample[] = (report.memory?.samples ?? []).map((s) => ({
    t_ms: s.t_us / 1000,
    worker: "local",
    rss_bytes: s.rss_bytes ?? null,
    allocated_bytes: s.allocated_bytes ?? null,
    active_bytes: s.active_bytes ?? null,
    resident_bytes: s.resident_bytes ?? null,
    retained_bytes: s.retained_bytes ?? null,
    mapped_bytes: s.mapped_bytes ?? null,
    top_ops: s.top_ops ?? [],
  }));
  let memorySummary: Record<string, unknown> | null = null;
  if (report.memory) {
    const { samples: _samples, ...rest } = report.memory;
    memorySummary = rest as unknown as Record<string, unknown>;
  }
  const lanes: ProfileLanes[] = (report.charts ?? []).map((c) => ({
    title: c.title,
    unit: c.unit,
    extent: c.extent,
    window_us: c.unit === "us" ? report.window_us : null,
    lanes: c.lanes,
  }));

  const header: ProfileHeader = {
    format: PROFILE_V1_FORMAT,
    schema_version: PROFILE_V1_SCHEMA_VERSION,
    capabilities: [],
    redacted: report.sql === null,
    query: {
      id: report.query_id || fileName || "offline-profile",
      hash: hashQueryText(report.sql || report.query_id || "offline-profile"),
      sql: report.sql,
      routing_mode: report.profile?.shuffle ? "distributed" : "local",
    },
    nodes: flat.nodes,
    plans: null,
  };
  const summary: ProfileSummary = {
    status: "succeeded",
    wall_ms: report.wall_ms ?? 0,
    query_timing_ns: report.profile?.query_timing_ns ?? null,
    operators: flat.operators,
    shuffle: report.profile?.shuffle ?? null,
    stage_memory: report.profile?.stage_memory ?? [],
    omitted_stage_memory_count: report.profile?.omitted_stage_memory_count ?? 0,
    memory_summary: memorySummary,
    groups: report.groups ?? [],
    driver_intervals: report.driver_intervals ?? [],
    dropped_intervals: report.dropped_intervals ?? 0,
    window_us: report.window_us ?? 0,
  };
  return finalizeParsed("legacy-offline-report", header, [], memSamples, lanes, summary, fileName);
}

export function fromJobRecord(job: JobRecord, redacted = false): ParsedProfile {
  const flat = job.profile
    ? flattenProfileTree(job.profile, redacted)
    : { nodes: [] as ProfilePlanNode[], operators: {} as Record<string, ProfileOperatorMetrics> };
  const rboTrace = job.rbo_trace ?? [];
  const plans: ProfilePlans | null = redacted
    ? null
    : job.logical_plan || job.optimized_plan || job.physical_plan || rboTrace.length > 0
      ? {
          logical: job.logical_plan,
          optimized: job.optimized_plan,
          physical: job.physical_plan,
          rbo_trace: rboTrace,
        }
      : null;

  const header: ProfileHeader = {
    format: PROFILE_V1_FORMAT,
    schema_version: PROFILE_V1_SCHEMA_VERSION,
    capabilities: [],
    redacted,
    query: {
      id: job.job_id,
      hash: hashQueryText(job.sql || job.job_id),
      sql: redacted ? null : job.sql,
      routing_mode:
        job.routing_mode === "DistributedCluster"
          ? "distributed"
          : job.routing_mode === "LocalScaleUp"
            ? "local"
            : null,
      started_at_ms: job.started_at_ms ?? job.submitted_at_ms,
    },
    nodes: flat.nodes,
    plans,
  };
  const summary: ProfileSummary = {
    status: job.state.toLowerCase(),
    wall_ms: job.wall_ms,
    error: redacted ? (job.error_code ?? null) : (job.error ?? null),
    query_timing_ns: job.profile?.query_timing_ns ?? null,
    operators: flat.operators,
    shuffle: job.profile?.shuffle ?? null,
    stage_memory: job.profile?.stage_memory ?? [],
    omitted_stage_memory_count: job.profile?.omitted_stage_memory_count ?? 0,
  };
  return finalizeParsed("job-record", header, [], [], [], summary, `${job.job_id}.gprof.jsonl`);
}

export function parseProfileText(rawText: string, fileName?: string): ParsedProfile {
  const trimmed = rawText.trim();
  if (!trimmed) {
    throw new Error("Profile file is empty");
  }
  const lines = trimmed
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l.length > 0);

  // Try NDJSON first when first line is a complete JSON object with a profile/flow discriminator.
  let firstObj: Record<string, unknown> | null = null;
  try {
    const parsed = JSON.parse(lines[0]) as unknown;
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      firstObj = parsed as Record<string, unknown>;
    }
  } catch {
    // Might be a multi-line pretty-printed JSON document.
  }

  if (firstObj) {
    if (firstObj.t === "header" && typeof firstObj.format === "string") {
      return parseProfileV1Lines(lines, fileName);
    }
    if (typeof firstObj.format === "string" && firstObj.format.startsWith("goose-flow-")) {
      return parseLegacyFlowV0Lines(lines, fileName);
    }
  }

  // Fallback: single JSON object (OfflineReport, legacy distributed/local profile.json, or JobRecord).
  const full = JSON.parse(trimmed) as Record<string, unknown>;
  if (full.t === "header" && typeof full.format === "string") {
    return parseProfileV1Lines([trimmed], fileName);
  }
  if (typeof full.job_id === "string" && typeof full.state === "string") {
    return fromJobRecord(full as unknown as JobRecord, false);
  }
  if (full.kind === "distributed" && ("operators" in full || "shuffle" in full)) {
    const ops = (full.operators as ProfileNodeDto | null) ?? null;
    if (ops && full.shuffle) {
      ops.shuffle = full.shuffle as ShuffleProfileDto;
    }
    return fromOfflineReport(
      {
        query_id: String(full.query_id ?? fileName ?? "distributed-profile"),
        sql: null,
        wall_ms: Number(full.wall_ms ?? 0),
        profile: ops,
        charts: [],
        groups: [],
        driver_intervals: [],
        window_us: 0,
        dropped_intervals: 0,
      },
      fileName,
    );
  }
  if ("query_id" in full && ("charts" in full || "profile" in full || "groups" in full)) {
    return fromOfflineReport(
      {
        query_id: String(full.query_id ?? fileName ?? "profile"),
        sql: typeof full.sql === "string" ? full.sql : null,
        wall_ms:
          typeof full.wall_ms === "number"
            ? full.wall_ms
            : typeof full.query_wall_ns === "number"
              ? full.query_wall_ns / 1e6
              : 0,
        profile: (full.profile as ProfileNodeDto | null) ?? null,
        charts: Array.isArray(full.charts) ? (full.charts as OfflineReport["charts"]) : [],
        memory: full.memory as OfflineReport["memory"],
        groups: Array.isArray(full.groups) ? (full.groups as OfflineReport["groups"]) : [],
        driver_intervals: Array.isArray(full.driver_intervals)
          ? (full.driver_intervals as OfflineReport["driver_intervals"])
          : [],
        window_us: typeof full.window_us === "number" ? full.window_us : 0,
        dropped_intervals: typeof full.dropped_intervals === "number" ? full.dropped_intervals : 0,
      },
      fileName,
    );
  }
  throw new Error(
    "Unrecognized profile file (expected goose-profile-v1 .gprof.jsonl, goose-flow-v0 .jsonl, or legacy profile.json)",
  );
}

export async function readProfileFile(file: File): Promise<ParsedProfile> {
  if (!file.name.toLowerCase().endsWith(".gz") && file.size > MAX_CLIENT_PROFILE_BYTES) {
    throw new Error(
      `Profile file (${Math.round(file.size / (1024 * 1024))} MiB) exceeds the 64 MiB browser limit; re-export with --max-bytes 16MiB or gzip it first`,
    );
  }
  let text: string;
  if (file.name.toLowerCase().endsWith(".gz")) {
    if (typeof DecompressionStream === "undefined") {
      throw new Error("This browser does not support gzip decompression (.gz); decompress first");
    }
    const ds = new DecompressionStream("gzip");
    const decompressed = file.stream().pipeThrough(ds);
    text = await new Response(decompressed).text();
    if (text.length > MAX_CLIENT_PROFILE_BYTES) {
      throw new Error(
        `Decompressed profile (${Math.round(text.length / (1024 * 1024))} MiB) exceeds the 64 MiB browser limit; re-export with --max-bytes 16MiB`,
      );
    }
  } else {
    text = await file.text();
  }
  return parseProfileText(text, file.name);
}

export function serializeToProfileV1Ndjson(doc: ParsedProfile, redact = false): string {
  const header: ProfileHeader = {
    ...doc.header,
    format: PROFILE_V1_FORMAT,
    schema_version: PROFILE_V1_SCHEMA_VERSION,
    redacted: doc.header.redacted || redact,
    query: {
      ...doc.header.query,
      sql: doc.header.redacted || redact ? null : doc.header.query.sql,
    },
    nodes: (doc.header.redacted || redact
      ? doc.header.nodes.map((n) => ({ ...n, label: n.kind, table: null }))
      : doc.header.nodes),
    plans: doc.header.redacted || redact ? null : doc.header.plans,
  };
  header.capabilities = computeCapabilities(header, doc.ticks, doc.memSamples, doc.lanes, doc.summary);
  const out: string[] = [JSON.stringify({ t: "header", ...header })];
  for (const tick of doc.ticks) out.push(JSON.stringify({ t: "tick", ...tick }));
  for (const mem of doc.memSamples) out.push(JSON.stringify({ t: "mem", ...mem }));
  for (const lane of doc.lanes) out.push(JSON.stringify({ t: "lanes", ...lane }));
  if (doc.summary) {
    const summary: ProfileSummary =
      doc.header.redacted || redact ? { ...doc.summary, error: null } : doc.summary;
    out.push(JSON.stringify({ t: "summary", ...summary }));
  }
  return `${out.join("\n")}\n`;
}

export function diffProfiles(baseline: ParsedProfile, candidate: ParsedProfile): ProfileDiff {
  const baseWallMs = baseline.summary?.wall_ms ?? baseline.flow?.durationMs ?? 0;
  const candWallMs = candidate.summary?.wall_ms ?? candidate.flow?.durationMs ?? 0;
  const deltaWallMs = candWallMs - baseWallMs;
  const speedup = candWallMs > 0 && baseWallMs > 0 ? baseWallMs / candWallMs : null;

  const baseById = new Map<string, ProfilePlanNode>();
  for (const n of baseline.header.nodes) baseById.set(n.id, n);
  const candById = new Map<string, ProfilePlanNode>();
  for (const n of candidate.header.nodes) candById.set(n.id, n);

  const ids = Array.from(new Set([...baseById.keys(), ...candById.keys()]));
  const operators: OperatorDiffRow[] = ids.map((id) => {
    const bn = baseById.get(id);
    const cn = candById.get(id);
    const bm = baseline.summary?.operators?.[id];
    const cm = candidate.summary?.operators?.[id];
    const baseOpWall = bm?.wall_time_ms ?? 0;
    const candOpWall = cm?.wall_time_ms ?? 0;
    return {
      id,
      kind: cn?.kind ?? bn?.kind ?? "Operator",
      label: cn?.label ?? bn?.label ?? id,
      baseWallMs: baseOpWall,
      candWallMs: candOpWall,
      deltaWallMs: candOpWall - baseOpWall,
      ratioWall: baseOpWall > 0 && candOpWall > 0 ? candOpWall / baseOpWall : null,
      baseRowsOut: bm?.rows_out ?? 0,
      candRowsOut: cm?.rows_out ?? 0,
      baseBytesScanned: bm?.bytes_scanned ?? 0,
      candBytesScanned: cm?.bytes_scanned ?? 0,
      baseSpilledBytes: bm?.spilled_bytes ?? 0,
      candSpilledBytes: cm?.spilled_bytes ?? 0,
    };
  });
  operators.sort((a, b) => Math.abs(b.deltaWallMs) - Math.abs(a.deltaWallMs));

  return { baseWallMs, candWallMs, deltaWallMs, speedup, operators };
}
