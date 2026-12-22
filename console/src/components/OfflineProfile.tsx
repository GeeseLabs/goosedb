import { useEffect, useRef, useState } from "react";
import { fmtBytes } from "../lib/format";
import { endpointLabel, summarizeShuffle } from "../lib/shuffleHeatmap";
import type { CriticalPath, ProfileNodeDto, TaskAttempt, TaskStage } from "../types";
import { ProfileDag } from "./ProfileDag";
import { ShuffleHeatmap } from "./ShuffleHeatmap";

interface Details { operator_id?: string; input_rows?: number; output_rows?: number; pipeline?: number; driver?: number }
interface Bucket { count: number; states: Record<string, number> }
interface Bar { start: number; width: number; label: string; category: string; details?: Details; bucket?: Bucket }
interface Group extends Details {
  tid: number; operator: string; phase?: string; state: string; wall_ns: number; thread_cpu_ns?: number;
}
interface Driver { pipeline: number; driver: number; state: string; wall_ns: number }
interface Selection { label: string; ids?: string[]; group?: Group; bar?: Bar; lane?: string }
interface Focus { bar: Bar; lane: number }

interface Lane { name: string; bars: Bar[] }
interface Chart { title: string; unit: string; extent: number; lanes: Lane[] }
interface ActiveOperator {
  operator: string;
  operator_id?: string;
  phase?: string;
  state: string;
  threads: number;
}
interface RssBreakdown {
  allocated_bytes: number;
  slab_overhead_bytes: number;
  dirty_pages_bytes: number;
  non_jemalloc_rss_bytes: number;
  retained_bytes?: number;
}
interface MemoryPeak {
  t_us: number;
  rss_bytes?: number;
  allocated_bytes?: number;
  active_bytes?: number;
  resident_bytes?: number;
  retained_bytes?: number;
  mapped_bytes?: number;
  breakdown?: RssBreakdown;
  active_operators: ActiveOperator[];
}
interface MemoryPoint {
  t_us: number;
  rss_bytes?: number;
  allocated_bytes?: number;
  active_bytes?: number;
  resident_bytes?: number;
  retained_bytes?: number;
  mapped_bytes?: number;
  top_ops?: string[];
}
interface HeapDumpInfo {
  file: string;
  t_ns: number;
  allocated_bytes?: number;
  resident_bytes?: number;
  rss_bytes?: number;
}
interface MemoryReport {
  interval_ms: number;
  extent_us: number;
  vm_hwm_bytes?: number;
  sampled_peak_rss_bytes?: number;
  vm_hwm_gap_pct?: number;
  between_samples_warning: boolean;
  heap_dump?: HeapDumpInfo;
  peak_rss?: MemoryPeak;
  peak_allocated?: MemoryPeak;
  peak_resident?: MemoryPeak;
  samples: MemoryPoint[];
}
export interface OfflineReport {
  query_id: string;
  sql: string | null;
  groups: Group[];
  driver_intervals: Driver[];
  window_us: number;
  wall_ms: number;
  profile: ProfileNodeDto | null;
  charts: Chart[];
  memory?: MemoryReport;
  dropped_intervals: number;
}

const colors: Record<string, string> = {
  compute: "#247865", spill: "#a45220", driver: "#6656a3", cpu: "#b04d29", heap: "#7c3aed",
};
const laneHeight = 24;
const unknownAttribution = "Attribution unknown";

function firstVisible(bars: Bar[], start: number) {
  let low = 0, high = bars.length;
  while (low < high) {
    const mid = low + Math.floor((high - low) / 2);
    if (bars[mid].start + bars[mid].width < start) low = mid + 1;
    else high = mid;
  }
  return low;
}

function useContainerWidth(ref: React.RefObject<HTMLDivElement | null>): number {
  const [pixels, setPixels] = useState(800);
  useEffect(() => {
    if (!ref.current) return;
    const observer = new ResizeObserver(([entry]) => setPixels(Math.max(1, Math.floor(entry.contentRect.width))));
    observer.observe(ref.current);
    return () => observer.disconnect();
  }, [ref]);
  return pixels;
}

function ZoomToolbar({ extent, window: [start, end], setWindow, label, panLabel }: {
  extent: number; window: [number, number]; setWindow: (next: [number, number]) => void; label: string; panLabel: string;
}) {
  const duration = end - start;
  const zoom = (factor: number) => {
    const size = Math.min(extent, Math.max(duration * factor, extent / 1_000_000));
    const left = Math.max(0, Math.min(extent - size, start + (duration - size) / 2));
    setWindow([left, left + size]);
  };
  return <div className="offline-tools">
    <button type="button" onClick={() => zoom(0.5)}>Zoom in</button>
    <button type="button" disabled={duration >= extent} onClick={() => zoom(2)}>Zoom out</button>
    <button type="button" disabled={duration >= extent} onClick={() => setWindow([0, extent])}>Reset</button>
    <span>{label}</span>
    {duration < extent && <input type="range" aria-label={panLabel} min="0" max={extent - duration} step="any" value={start}
      onChange={(e) => { const left = Number(e.target.value); setWindow([left, left + duration]); }} />}
  </div>;
}

function ActiveOperatorsTable({ title, operators }: { title: string; operators: ActiveOperator[] }) {
  if (operators.length === 0) return null;
  return <>
    <h4>{title}</h4>
    <table className="goose-table">
      <thead><tr><th>Operator</th><th>Phase</th><th>State</th><th>Instance</th><th>Active threads</th></tr></thead>
      <tbody>{operators.map((op, i) => <tr key={i}>
        <td>{op.operator}</td><td>{op.phase ?? "–"}</td><td>{op.state}</td><td>{op.operator_id ?? "–"}</td><td>{op.threads}</td>
      </tr>)}</tbody>
    </table>
  </>;
}

function ProfileChart({ chart, onSelect, focus }: { chart: Chart; onSelect: (s: Selection) => void; focus?: Focus }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const container = useRef<HTMLDivElement>(null);
  const pixels = useContainerWidth(container);
  const [window, setWindow] = useState<[number, number]>([0, chart.extent]);
  const [selected, setSelected] = useState<{ lane: string; bar: Bar } | null>(null);
  const [start, end] = window;
  const duration = end - start;
  const margin = Math.min(190, Math.floor(pixels * .28));
  const plotWidth = Math.max(1, pixels - margin);
  const height = chart.lanes.length * laneHeight;

  useEffect(() => {
    const el = canvas.current;
    if (!el || duration <= 0) return;
    const scale = globalThis.devicePixelRatio || 1;
    el.width = Math.round(pixels * scale);
    el.height = Math.round(height * scale);
    const ctx = el.getContext("2d");
    if (!ctx) return;
    ctx.scale(scale, scale);
    ctx.font = "12px sans-serif";
    chart.lanes.forEach((lane, row) => {
      const y = row * laneHeight;
      ctx.fillStyle = "#3d4247";
      ctx.fillText(lane.name, 2, y + 16, margin - 6);
      for (let i = firstVisible(lane.bars, start); i < lane.bars.length; i++) {
        const bar = lane.bars[i];
        if (bar.start >= end) break;
        const x = margin + (Math.max(start, bar.start) - start) * plotWidth / duration;
        const width = (Math.min(end, bar.start + bar.width) - Math.max(start, bar.start)) * plotWidth / duration;
        ctx.fillStyle = colors[bar.category] || "#4788a4";
        ctx.fillRect(x, y + 2, Math.max(width, .7), laneHeight - 4);
        if (width > 65) {
          ctx.save();
          ctx.beginPath(); ctx.rect(x, y, width, laneHeight); ctx.clip();
          ctx.fillStyle = "#fff"; ctx.fillText(bar.label, x + 5, y + 16);
          ctx.restore();
        }
      }
    });
  }, [chart, duration, end, height, margin, pixels, plotWidth, start]);

  useEffect(() => {
    if (!focus) return;
    const {bar, lane} = focus;
    const pad = Math.max(bar.width * .15, chart.extent / 1_000_000);
    setWindow([Math.max(0, bar.start - pad), Math.min(chart.extent, bar.start + bar.width + pad)]);
    if (container.current) {
      container.current.scrollTop = lane * laneHeight;
      container.current.scrollIntoView({ block: "nearest" });
    }
  }, [focus, chart.extent]);

  function hit(event: React.MouseEvent<HTMLCanvasElement>) {
    const rect = event.currentTarget.getBoundingClientRect();
    const x = event.clientX - rect.left;
    const lane = chart.lanes[Math.floor((event.clientY - rect.top) / laneHeight)];
    if (!lane || x < margin) return null;
    const time = start + (x - margin) * duration / plotWidth;
    const bar = lane.bars[firstVisible(lane.bars, time)];
    return bar && bar.start <= time ? { lane: lane.name, bar } : null;
  }

  return <section className="offline-chart">
    <h2>{chart.title}</h2>
    {chart.extent > 0 && chart.lanes.length ? <>
      <ZoomToolbar extent={chart.extent} window={window} setWindow={setWindow}
        label={`${start.toLocaleString()}–${end.toLocaleString()} ${chart.unit}`} panLabel={`Pan ${chart.title}`} />
      <div ref={container} className="offline-lanes">
        <canvas ref={canvas} style={{ width: "100%", height }} aria-label={chart.title}
          onMouseMove={(event) => setSelected(hit(event))}
          onMouseLeave={() => setSelected(null)}
          onClick={(event) => {
            const target = hit(event);
            if (target) onSelect({ ...target, label: target.bar.label, ids: target.bar.details?.operator_id ? [target.bar.details.operator_id] : [] });
          }} />
      </div>
      <p className="offline-caption">{selected ? describe(selected.bar, selected.lane, chart.unit) : "Point to an interval for measurements. Click to keep its details open."}</p>
    </> : <p>No samples in the query window.</p>}
  </section>;
}

function number(value: number | null | undefined) {
  return value == null ? "unmeasured" : value.toLocaleString(undefined, {maximumFractionDigits: 3});
}

function describe(bar: Bar, lane: string, unit: string) {
  const parts = [lane, bar.label, bar.category];
  if (bar.bucket) {
    const recorded = Object.values(bar.bucket.states).reduce((sum, us) => sum + us, 0);
    parts.push(`recorded ${number(recorded)} ${unit}`, `span ${number(bar.width)} ${unit}`);
  } else {
    parts.push(`${number(bar.width)} ${unit}`);
  }
  if (bar.details && bar.category !== "driver") {
    parts.push(`rows in ${number(bar.details.input_rows)} / out ${number(bar.details.output_rows)}`);
  }
  return parts.join(" · ");
}

function stateTotals(rows: {state: string; wall_ns: number}[]) {
  const totals = new Map<string, number>();
  for (const row of rows) totals.set(row.state, (totals.get(row.state) ?? 0) + row.wall_ns);
  return [...totals].sort((a,b) => b[1] - a[1]);
}

function Measurements({ selection, report, locate }: { selection: Selection; report: OfflineReport; locate: (target: Focus) => void }) {
  const {bar, group, ids} = selection;
  const groups = group ? [group] : report.groups.filter(g => g.operator_id && ids?.includes(g.operator_id));
  const totals = stateTotals(groups);
  const timeline = report.charts.find(c => c.unit === "µs");
  let first: Focus | undefined;
  if (timeline) {
    for (const [index, lane] of timeline.lanes.entries()) {
      const match = lane.bars.find(b => bar ? b === bar : Boolean(b.details?.operator_id && ids?.includes(b.details.operator_id)));
      if (match && (!first || match.start < first.bar.start)) first = {bar: match, lane: index};
    }
  }
  const waits = totals.filter(([name]) => !["compute", "spill", "scheduler idle", "unattributed"].includes(name));
  return <section className="offline-detail" aria-label="Selected measurements">
    <h3>{selection.label}</h3>
    {bar && <p>{describe(bar, selection.lane ?? "", bar.category === "cpu" ? "samples" : bar.category === "heap" ? "bytes" : "µs")}</p>}
    {bar?.bucket && <>
      <p>{number(bar.start)}–{number(bar.start + bar.width)} µs · {number(bar.bucket.count)} recorded intervals</p>
      <dl>{Object.entries(bar.bucket.states).map(([state, us]) => <div key={state}><dt>{state}</dt><dd>{number(us)} µs</dd></div>)}</dl>
    </>}
    {bar?.category === "driver" && <p>Logical driver · pipeline {bar.details?.pipeline} · driver {bar.details?.driver}. This time can overlap thread activity.</p>}
    {groups.length > 0 ? <>
      <p>{ids?.length ? `Instance ${ids.join(", ")} · ` : `${unknownAttribution} · `}{group ? `Thread ${group.tid} · ${group.phase ?? group.state}` : "Totals across recorded threads"}</p>
      <dl><div><dt>Exclusive thread wall time</dt><dd>{number(groups.reduce((n,g) => n + g.wall_ns, 0) / 1e6)} ms</dd></div>
        <div><dt>Thread CPU time</dt><dd>{groups.every(g => g.thread_cpu_ns != null) ? number(groups.reduce((n,g) => n + g.thread_cpu_ns!, 0) / 1e6) + " ms" : "unmeasured"}</dd></div>
        {group && <><div><dt>Input rows</dt><dd>{number(group.input_rows)}</dd></div><div><dt>Output rows</dt><dd>{number(group.output_rows)}</dd></div></>}
      </dl>
      <h4>Wait reasons</h4>
      {waits.length ? <dl>{waits.map(([state, ns]) => <div key={state}><dt>{state}</dt><dd>{number(ns / 1e6)} ms</dd></div>)}</dl> : <p>No operator wait recorded in this selection.</p>}
    </> : !bar?.bucket && bar?.category !== "cpu" && bar?.category !== "heap" && bar?.category !== "driver" && <p>{ids?.length ? "No wait totals recorded for this instance." : unknownAttribution}</p>}
    {first && <button type="button" onClick={() => first && locate(first)}>Show recorded interval</button>}
  </section>;
}

const phaseNames = ["Execution CPU", "Upstream wait", "Send credit wait", "Spill I/O", "Unobserved", "Wait for other drivers"];
const ms = (ns: number | null | undefined) => ns == null ? "–" : number(ns / 1e6);

const scenarios: Record<string, string> = {
  balanced_fragments: "Equalize fragment durations within each stage",
  credit_wait: "Remove sampled send credit waits",
  upstream_wait: "Remove sampled upstream waits",
  spill_io: "Remove sampled spill I/O",
  driver_tail: "Remove sampled waits for the last driver",
  scan_io: "Remove sampled scan I/O",
  pool_queue_wait: "Remove sampled pool queue waits",
  dispatch_gaps: "Remove gaps after dependencies finish",
};

function CriticalPathReport({analysis}: {analysis?: CriticalPath}) {
  const [showAll, setShowAll] = useState(false);
  if (!analysis || "unavailable" in analysis) {
    return <p className="offline-caption">Critical path unavailable. {analysis?.unavailable ?? "This capture has no recorded stage dependencies."}</p>;
  }
  const {span_ns: span, groups, path, savings_ns} = analysis;
  const origin = Math.min(...groups.map(g => g.start_ns));
  const pct = (ns: number) => 100 * ns / Math.max(1, span);
  const visible = groups.filter(g => showAll || path.includes(g.id)).sort((a,b) => a.start_ns - b.start_ns);
  const names = new Map(groups.map(g => [g.id, g.stages.join(" + ")]));
  return <section className="offline-path">
    <h2>Critical path</h2>
    <div className="offline-tools">
      <strong>{ms(span)} ms</strong> from first dispatch to last reply
      {path.length < groups.length && <button type="button" onClick={() => setShowAll(!showAll)}>
        {showAll ? "Show only the critical path" : `Show all ${groups.length} groups`}
      </button>}
    </div>
    <p className="offline-caption">Highlighted stages form one observed path. A + joins two streaming stages that ran together. The last column estimates time saved if only that group took half as long.</p>
    <div className="offline-path-scroll">
      <table className="goose-table"><thead><tr><th>Stage</th><th>Operators</th><th>After</th><th>Measured interval</th>
        <th>Span (ms)</th><th>Gap (ms)</th><th>Saved at 2× (ms)</th></tr></thead>
        <tbody>{visible.map(g => <tr key={g.id} className={path.includes(g.id) ? "selected" : ""}>
          <td>{names.get(g.id)}</td><td>{g.operators?.join(" · ") || "–"}</td>
          <td>{g.predecessors.map(id => names.get(id)).join(", ") || "–"}</td>
          <td><div className="offline-path-track" title={`${ms(g.start_ns - origin)}–${ms(g.end_ns - origin)} ms`}>
            <div style={{marginLeft: `${pct(g.start_ns - origin)}%`, width: `${pct(g.end_ns - g.start_ns)}%`}} />
          </div></td>
          <td>{ms(g.end_ns - g.start_ns)}</td><td>{ms(g.gap_ns)}</td><td>{ms(g.half_span_savings_ns)}</td>
        </tr>)}</tbody>
      </table>
    </div>
    <h3>Counterfactual estimates</h3>
    <p className="offline-caption">Each replay changes one condition and recomputes the longest path with the same dependencies. Changes in resource contention are unmodeled. Savings overlap and cannot be added. Gaps can include coordinator work.</p>
    <div className="offline-path-scroll">
      <table className="goose-table"><thead><tr><th>Scenario</th><th>Saved (ms)</th><th>Estimated span (ms)</th><th>Reduction</th></tr></thead>
        <tbody>{Object.entries(savings_ns).sort((a,b) => b[1] - a[1]).map(([name, saved]) =>
          <tr key={name}><td>{scenarios[name] ?? name}</td><td>{ms(saved)}</td>
            <td>{ms(span - saved)}</td><td>{number(pct(saved))}%</td></tr>)}</tbody>
      </table>
    </div>
  </section>;
}

function AttemptTable({attempts}: {attempts: TaskAttempt[]}) {
  return <table className="goose-table"><thead><tr><th>Worker / shard</th><th>Start–end (ms)</th><th>Input rows</th><th>Wall (ms)</th>{phaseNames.map(p=><th key={p}>{p} (ms)</th>)}<th>Largest driver spread (ms)</th><th>Last driver</th></tr></thead>
    <tbody>{attempts.map(a=><tr key={a.attempt ?? a.worker + "/" + a.shard + "/" + a.start_ns}><td>{a.worker} / {a.shard}{a.attempt != null && <> · #{a.attempt}</>}{a.replay && " · replay"}{!a.success && " · failed"}</td>
      <td>{ms(a.start_ns)}–{ms(a.end_ns)}</td><td>{a.input_rows == null ? "–" : number(a.input_rows)}</td><td>{ms(a.wall_ns)}</td>
      {phaseNames.map((p,i)=><td key={p}>{ms(a.phase_ns[i])}</td>)}<td>{ms(a.driver_skew_ns)}</td><td>{a.slowest_driver ?? "–"}</td></tr>)}</tbody></table>;
}
function StageTails({stage}: {stage: TaskStage}) {
  const wall=stage.wall_ns, buckets=stage.buckets;
  return <details><summary>Stage {stage.stage}{wall && ` · ${wall.n} attempts · max/p50 ${stage.max_p50?.toFixed(2) ?? "–"}`}{stage.long_tail && " · long tail"}{stage.truncated && " · detail truncated"}</summary>
    {wall && <><p>{stage.evidence}. {stage.replays} replays, {stage.failures} failed attempts.</p>
      <table className="goose-table"><thead><tr><th>Duration (ms)</th><th>p50</th><th>p90</th><th>Max</th></tr></thead>
      <tbody>{[wall,...(stage.phase_ns ?? [])].map((v,i)=><tr key={i}><th>{i===0 ? "Attempt wall" : phaseNames[i-1]}</th><td>{ms(v.p50)}</td><td>{ms(v.p90)}</td><td>{ms(v.max)}</td></tr>)}</tbody></table>
      {wall.approximate && <p>Quantiles use upper bounds within 12.5% of the observed value. Max/p50 is a lower bound.</p>}</>}
    {(stage.unobserved_fraction ?? 0)>0.1 && <p>{number((stage.unobserved_fraction ?? 0)*100)}% of attempt wall time is unobserved. This includes dispatch, scheduling and work outside the sampled driver path.</p>}
    {stage.slowest && <><h4>Slowest attempts</h4><AttemptTable attempts={stage.slowest}/></>}
    {stage.details && <details><summary>Sampled attempts</summary><AttemptTable attempts={stage.details}/></details>}
    {buckets && <><h4>Exchange buckets</h4><table className="goose-table"><thead><tr><th>Measure</th><th>p50</th><th>p90</th><th>Max</th><th>Max/mean</th></tr></thead>
      <tbody>{(["rows","bytes"] as const).map(k=><tr key={k}><th>{k}</th><td>{number(buckets[k].p50 ?? 0)}</td><td>{number(buckets[k].p90 ?? 0)}</td><td>{number(buckets[k].max)}</td><td>{(k==="rows" ? buckets.row_max_mean : buckets.byte_max_mean)?.toFixed(2) ?? "–"}</td></tr>)}</tbody></table>
      <table className="goose-table"><thead><tr><th>Largest buckets by bytes</th><th>Rows</th><th>Bytes</th></tr></thead><tbody>{buckets.largest_by_bytes.map(([id,r,b])=><tr key={id}><th>{id}</th><td>{number(r)}</td><td>{number(b)}</td></tr>)}</tbody></table></>}
  </details>;
}

const memSeries: { key: keyof MemoryPoint; label: string; color: string }[] = [
  { key: "rss_bytes", label: "OS RSS", color: "#18181b" },
  { key: "resident_bytes", label: "jemalloc resident", color: "#2563eb" },
  { key: "active_bytes", label: "jemalloc active", color: "#0d9488" },
  { key: "allocated_bytes", label: "jemalloc allocated", color: "#16a34a" },
  { key: "retained_bytes", label: "jemalloc retained", color: "#9333ea" },
];

function MemoryTimeline({ memory }: { memory: MemoryReport }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const container = useRef<HTMLDivElement>(null);
  const pixels = useContainerWidth(container);
  const [window, setWindow] = useState<[number, number]>([0, memory.extent_us]);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const [start, end] = window;
  const duration = end - start;
  const margin = Math.min(190, Math.floor(pixels * .28));
  const plotWidth = Math.max(1, pixels - margin);
  const plotHeight = 190;
  const topPad = 14;
  const bottomPad = 24;
  const height = topPad + plotHeight + bottomPad;

  const maxBytes = Math.max(
    1,
    memory.vm_hwm_bytes ?? 0,
    ...memory.samples.flatMap(s => [
      s.rss_bytes ?? 0,
      s.allocated_bytes ?? 0,
      s.active_bytes ?? 0,
      s.resident_bytes ?? 0,
      s.retained_bytes ?? 0,
    ]),
  );

  useEffect(() => {
    const el = canvas.current;
    if (!el || duration <= 0) return;
    const scale = globalThis.devicePixelRatio || 1;
    el.width = Math.round(pixels * scale);
    el.height = Math.round(height * scale);
    const ctx = el.getContext("2d");
    if (!ctx) return;
    ctx.scale(scale, scale);
    ctx.font = "11px sans-serif";

    ctx.fillStyle = "#fafafa";
    ctx.fillRect(margin, topPad, plotWidth, plotHeight);
    ctx.strokeStyle = "#d4d4d8";
    ctx.lineWidth = 1;
    ctx.strokeRect(margin, topPad, plotWidth, plotHeight);

    for (let i = 0; i <= 4; i++) {
      const frac = i / 4;
      const y = topPad + plotHeight - frac * plotHeight;
      ctx.strokeStyle = "#e4e4e7";
      ctx.beginPath();
      ctx.moveTo(margin, y);
      ctx.lineTo(margin + plotWidth, y);
      ctx.stroke();
      ctx.fillStyle = "#52525b";
      ctx.textAlign = "right";
      ctx.fillText(fmtBytes(maxBytes * frac), margin - 8, y + 4);
    }
    ctx.textAlign = "left";

    if (memory.vm_hwm_bytes != null) {
      const hy = topPad + plotHeight - (memory.vm_hwm_bytes / maxBytes) * plotHeight;
      ctx.save();
      ctx.strokeStyle = "#dc2626";
      ctx.setLineDash([4, 3]);
      ctx.beginPath();
      ctx.moveTo(margin, hy);
      ctx.lineTo(margin + plotWidth, hy);
      ctx.stroke();
      ctx.restore();
    }

    const toX = (tUs: number) => margin + (tUs - start) * plotWidth / duration;
    const toY = (bytes: number) => topPad + plotHeight - (bytes / maxBytes) * plotHeight;

    ctx.save();
    ctx.beginPath();
    ctx.rect(margin, topPad, plotWidth, plotHeight);
    ctx.clip();
    for (const s of memSeries) {
      ctx.strokeStyle = s.color;
      ctx.lineWidth = s.key === "rss_bytes" ? 2 : 1.5;
      ctx.beginPath();
      let started = false;
      for (const pt of memory.samples) {
        const val = pt[s.key];
        if (typeof val !== "number") continue;
        const x = toX(pt.t_us);
        const y = toY(val);
        if (!started) { ctx.moveTo(x, y); started = true; }
        else ctx.lineTo(x, y);
      }
      if (started) ctx.stroke();
    }

    if (memory.peak_rss && memory.peak_rss.t_us >= start && memory.peak_rss.t_us <= end) {
      const px = toX(memory.peak_rss.t_us);
      ctx.save();
      ctx.strokeStyle = "#dc2626";
      ctx.setLineDash([3, 3]);
      ctx.lineWidth = 1.25;
      ctx.beginPath();
      ctx.moveTo(px, topPad);
      ctx.lineTo(px, topPad + plotHeight);
      ctx.stroke();
      ctx.restore();
    }

    if (hoverIdx != null && memory.samples[hoverIdx]) {
      const hx = toX(memory.samples[hoverIdx].t_us);
      ctx.strokeStyle = "#71717a";
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(hx, topPad);
      ctx.lineTo(hx, topPad + plotHeight);
      ctx.stroke();
    }
    ctx.restore();

    ctx.fillStyle = "#52525b";
    ctx.fillText(`${(start / 1000).toFixed(1)} ms`, margin, height - 6);
    ctx.textAlign = "right";
    ctx.fillText(`${(end / 1000).toFixed(1)} ms`, margin + plotWidth, height - 6);
    ctx.textAlign = "left";
  }, [duration, end, height, hoverIdx, margin, maxBytes, memory, pixels, plotHeight, plotWidth, start]);

  function nearest(event: React.MouseEvent<HTMLCanvasElement>) {
    const rect = event.currentTarget.getBoundingClientRect();
    const x = event.clientX - rect.left;
    if (x < margin || memory.samples.length === 0) return null;
    const tUs = start + (x - margin) * duration / plotWidth;
    let best = 0;
    let bestDist = Math.abs(memory.samples[0].t_us - tUs);
    for (let i = 1; i < memory.samples.length; i++) {
      const d = Math.abs(memory.samples[i].t_us - tUs);
      if (d < bestDist) { bestDist = d; best = i; }
    }
    return best;
  }

  const hovered = hoverIdx != null ? memory.samples[hoverIdx] : null;
  const peak = memory.peak_rss;

  return <section className="offline-chart">
    <h2>Memory timeline</h2>
    <p>
      Interval {memory.interval_ms} ms · {memory.samples.length} samples
      {memory.sampled_peak_rss_bytes != null && <> · Sampled peak RSS <strong>{fmtBytes(memory.sampled_peak_rss_bytes)}</strong></>}
      {memory.vm_hwm_bytes != null && <> · Kernel VmHWM <strong>{fmtBytes(memory.vm_hwm_bytes)}</strong></>}
      {peak && <> · Peak RSS at <strong>{(peak.t_us / 1000).toFixed(1)} ms</strong></>}
      {memory.peak_allocated?.allocated_bytes != null && <> · Peak jemalloc allocated <strong>{fmtBytes(memory.peak_allocated.allocated_bytes)}</strong> at {(memory.peak_allocated.t_us / 1000).toFixed(1)} ms</>}
      {memory.heap_dump && <> · Peak heap dump ({memory.heap_dump.file}) at <strong>{(memory.heap_dump.t_ns / 1e6).toFixed(1)} ms</strong> ({fmtBytes(memory.heap_dump.allocated_bytes)} allocated)</>}
    </p>
    {memory.between_samples_warning && <p role="alert" style={{ color: "#92400e", background: "#fef3c7", padding: "6px 10px", borderRadius: 4 }}>
      峰值可能落在两次采样之间 / Peak may have occurred between samples: Kernel VmHWM ({fmtBytes(memory.vm_hwm_bytes)}) exceeds sampled peak RSS ({fmtBytes(memory.sampled_peak_rss_bytes)}) by +{memory.vm_hwm_gap_pct?.toFixed(1)}%.
    </p>}
    <div style={{ display: "flex", flexWrap: "wrap", gap: "12px", fontSize: 12, marginBottom: 6 }}>
      {memSeries.map(s => <span key={s.key} style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
        <span style={{ display: "inline-block", width: 12, height: 3, background: s.color }} />{s.label}
      </span>)}
      {memory.vm_hwm_bytes != null && <span style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
        <span style={{ display: "inline-block", width: 12, borderTop: "2px dashed #dc2626" }} />VmHWM
      </span>}
    </div>
    {memory.samples.length > 0 && memory.extent_us > 0 && <>
      <ZoomToolbar extent={memory.extent_us} window={window} setWindow={setWindow}
        label={`${(start / 1000).toFixed(1)}–${(end / 1000).toFixed(1)} ms`} panLabel="Pan Memory timeline" />
      <div ref={container}>
        <canvas ref={canvas} style={{ width: "100%", height }} aria-label="Memory timeline"
          onMouseMove={(e) => setHoverIdx(nearest(e))}
          onMouseLeave={() => setHoverIdx(null)} />
      </div>
      <p className="offline-caption">
        {hovered
          ? `t=${(hovered.t_us / 1000).toFixed(1)} ms · RSS ${fmtBytes(hovered.rss_bytes)} · resident ${fmtBytes(hovered.resident_bytes)} · active ${fmtBytes(hovered.active_bytes)} · allocated ${fmtBytes(hovered.allocated_bytes)} · retained ${fmtBytes(hovered.retained_bytes)}${hovered.top_ops?.length ? ` · active: ${hovered.top_ops.join(", ")}` : ""}`
          : "Point to the memory timeline to inspect OS RSS, jemalloc counters, and active operators."}
      </p>
    </>}
    {peak?.breakdown && <details open>
      <summary>Peak RSS breakdown at {(peak.t_us / 1000).toFixed(1)} ms ({fmtBytes(peak.rss_bytes)})</summary>
      <table className="goose-table">
        <thead><tr><th>Component</th><th>Size</th><th>Meaning</th></tr></thead>
        <tbody>
          <tr><th>jemalloc allocated</th><td>{fmtBytes(peak.breakdown.allocated_bytes)}</td><td>Live heap allocations tracked by jemalloc (<code>stats.allocated</code>)</td></tr>
          <tr><th>jemalloc slab / size-class overhead</th><td>{fmtBytes(peak.breakdown.slab_overhead_bytes)}</td><td>Internal fragmentation inside active pages (<code>active − allocated</code>)</td></tr>
          <tr><th>jemalloc dirty / muzzy pages</th><td>{fmtBytes(peak.breakdown.dirty_pages_bytes)}</td><td>Freed pages still resident in jemalloc before decay purge (<code>resident − active</code>)</td></tr>
          <tr><th>Non-jemalloc RSS</th><td>{fmtBytes(peak.breakdown.non_jemalloc_rss_bytes)}</td><td>OS RSS outside jemalloc (<code>rss − resident</code>): binary text/data, thread stacks, glibc/libc allocations, mmap&apos;d file pages, and foreign Arrow buffers</td></tr>
          <tr><th>jemalloc retained (virtual)</th><td>{fmtBytes(peak.breakdown.retained_bytes)}</td><td>Virtual address space retained for reuse (<code>stats.retained</code>, not necessarily RSS)</td></tr>
        </tbody>
      </table>
      <ActiveOperatorsTable title={`Active operators at peak RSS (${(peak.t_us / 1000).toFixed(1)} ms)`} operators={peak.active_operators} />
      {memory.peak_allocated && memory.peak_allocated.t_us !== peak.t_us && (
        <ActiveOperatorsTable title={`Active operators at peak jemalloc allocated (${(memory.peak_allocated.t_us / 1000).toFixed(1)} ms, ${fmtBytes(memory.peak_allocated.allocated_bytes)})`} operators={memory.peak_allocated.active_operators} />
      )}
    </details>}
  </section>;
}

export function OfflineProfile({ report }: { report: OfflineReport }) {
  const [selection, setSelection] = useState<Selection | null>(null);
  const [focus, setFocus] = useState<Focus>();
  const details = useRef<HTMLDivElement>(null);
  const choose = (s: Selection) => {
    setSelection(s);
    requestAnimationFrame(() => details.current?.scrollIntoView({block:"nearest"}));
  };
  const timeline = report.charts.find(c => c.unit === "µs");
  const grouped = timeline?.lanes.reduce((total,lane) => total + lane.bars.reduce((n,b) => n + (b.bucket?.count ?? 0), 0), 0) ?? 0;
  const idle = report.groups.filter(g => g.state === "scheduler idle" || g.state === "unattributed");
  return <main className="offline-report">
    <h1>Query {report.query_id} profile</h1>
    <p>Query wall time · {number(report.wall_ms)} ms</p>
    {report.sql && <details className="offline-sql"><summary>SQL statement</summary><pre>{report.sql}</pre></details>}
    {report.profile?.shuffle && <section>
      <CriticalPathReport analysis={report.profile.shuffle.critical_path} />
      {report.profile.shuffle.truncated && <p>Profile detail was truncated to fit its size budget.</p>}
      {Boolean(report.profile.shuffle.stages?.length) && <><h2>Fragment task durations</h2>{report.profile.shuffle.stages?.map(stage=><StageTails key={stage.stage} stage={stage}/>)}</>}
      <h2>Shuffle exchanges</h2>
      <ShuffleHeatmap shuffle={report.profile.shuffle} />
      {report.profile.shuffle.prior_attempt_missing && <p>Shuffle CPU is incomplete because an earlier query attempt was discarded.</p>}
      {Boolean(report.profile.shuffle.omitted_edge_count) && <p>Detail limit reached. {report.profile.shuffle.omitted_edge_count_estimated ? "Approximately " : ""}{number(report.profile.shuffle.omitted_edge_count)} edge identities contributed to the overflow totals.</p>}
      {report.profile.shuffle.missing_workers.length > 0 && <p>Missing measurements from {report.profile.shuffle.missing_workers.length} workers.</p>}
      {report.profile.shuffle.edges.length === 0 && <p>No shuffle measurements recorded.</p>}
      {(() => {
        const s = summarizeShuffle(report.profile.shuffle);
        if (!s || s.exchanges.length === 0) return null;
        return <table className="goose-table mono">
          <thead><tr><th>Exchange</th><th className="num">Wire</th><th className="num">Raw</th><th className="num">Ratio</th><th className="num">Edges</th><th>Hottest Pair</th><th className="num">CPU + Wait</th></tr></thead>
          <tbody>{s.exchanges.map((exId) => {
            const ex = s.byExchange.get(exId)!;
            const ratio = ex.wireBytes > 0 && ex.rawBytes > 0 ? `${(ex.rawBytes / ex.wireBytes).toFixed(2)}×` : "—";
            const top = ex.topPair ? `${endpointLabel(ex.topPair.senderKey)} → ${endpointLabel(ex.topPair.receiverKey)} (${fmtBytes(ex.topPair.wireBytes)})` : "—";
            return <tr key={exId}><td>Ex {exId}</td><td className="num">{fmtBytes(ex.wireBytes)}</td><td className="num">{fmtBytes(ex.rawBytes)}</td><td className="num">{ratio}</td><td className="num">{number(ex.edgeCount)}</td><td>{top}</td><td className="num">{number(ex.timeMs)} ms</td></tr>;
          })}</tbody>
        </table>;
      })()}
      {report.profile.shuffle.edges.length > 0 && <details>
        <summary>Raw edge counters ({number(report.profile.shuffle.edges.length)} recorded edges)</summary>
        {report.profile.shuffle.edges.map(({exchange, sender, receiver, counters}) =>
          <details key={`${exchange}/${sender}/${receiver}`}>
            <summary>Exchange {exchange} · worker {sender ?? "shared"} → {receiver ?? "shared"}</summary>
            <table className="goose-table"><thead><tr><th>Measurement</th><th>Value</th></tr></thead>
              <tbody>{Object.entries(counters).map(([metric, value]) => {
                const duration = metric.endsWith("_ns");
                const label = (duration ? metric.slice(0, -3) : metric).replaceAll("_", " ");
                return <tr key={metric}><th scope="row">{label}</th><td>{duration ? number(value / 1e6) + " ms" : number(value)}</td></tr>;
              })}</tbody>
            </table>
          </details>)}
      </details>}
    </section>}
    <h2>Operators</h2>
    {report.profile && <ProfileDag profile={report.profile} unknownAttributionLabel={unknownAttribution} onSelect={node => choose({label: node.operator, ids: node.local_operator_ids})} />}
    {report.groups.length > 0 && <label className="offline-picker">Recorded operator groups
      <select aria-label="Recorded operator group" value={selection?.group ? report.groups.indexOf(selection.group) : ""} onChange={e => {
        if (e.target.value === "") { setSelection(null); return; }
        const group = report.groups[Number(e.target.value)];
        choose({group, label: group.operator, ids: group.operator_id ? [group.operator_id] : []});
      }}>
        <option value="">Select a group</option>
        {report.groups.map((g,i) => <option key={i} value={i}>{g.operator} · {g.state} · {g.phase ?? "all phases"} · thread {g.tid} · pipeline {g.pipeline ?? "–"} / driver {g.driver ?? "–"} · {g.operator_id ? `instance ${g.operator_id}` : unknownAttribution}</option>)}
      </select>
    </label>}
    <div ref={details}>{selection && <Measurements selection={selection} report={report} locate={setFocus} />}</div>
    {idle.length > 0 && <details><summary>Thread idle and unattributed time</summary><dl>{stateTotals(idle).map(([s,n]) => <div key={s}><dt>{s}</dt><dd>{number(n/1e6)} ms</dd></div>)}</dl></details>}
    {report.driver_intervals.length > 0 && <details><summary>Logical driver waits</summary><table className="goose-table"><thead><tr><th>Pipeline</th><th>Driver</th><th>State</th><th>Time (ms)</th></tr></thead>
      <tbody>{report.driver_intervals.map((d,i) => <tr key={i}><td>{d.pipeline}</td><td>{d.driver}</td><td>{d.state}</td><td>{number(d.wall_ns/1e6)}</td></tr>)}</tbody></table></details>}
    {report.dropped_intervals > 0 && <p>{number(report.dropped_intervals)} intervals dropped during capture. Operator summaries include their time.</p>}
    {grouped > 0 && <p>{number(grouped)} recorded intervals grouped for export in {number(report.window_us)} µs windows. Operator summaries retain their original values.</p>}
    {report.memory && <MemoryTimeline memory={report.memory} />}
    {report.charts.map(chart => <ProfileChart chart={chart} key={chart.title} onSelect={choose} focus={chart === timeline ? focus : undefined} />)}
  </main>;
}
