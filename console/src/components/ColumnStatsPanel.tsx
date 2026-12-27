import { X } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { api } from "../api";
import { columnTypeGlyph, fmtNum, formatNumericText } from "../lib/format";
import { computeColumnStats, type ColumnQuickStats } from "../lib/sql";
import { computeNumericBoxGeometry, detectConstantColumn, type SummarizeColumnRow } from "../lib/tableSummary";
import type { ColumnStatsDto, FieldDto, JobColumnStatsResponse, ResultFilterSpec } from "../types";

interface NormalizedColStat extends ColumnQuickStats {
  distinctCapped?: boolean;
  rawMin?: string;
  rawMax?: string;
  std?: number;
  q25?: number;
  q50?: number;
  q75?: number;
}

function fmtEdge(n: number): string {
  return Number.isInteger(n) ? fmtNum(n) : n.toFixed(1);
}

function fmtBound(raw: string): string {
  return formatNumericText(raw) ?? raw;
}

function dtoToStat(dto: ColumnStatsDto): NormalizedColStat {
  return {
    nonNull: dto.non_null,
    nullCount: dto.null_count,
    nullPct: dto.null_pct,
    distinct: dto.distinct,
    distinctCapped: dto.distinct_capped,
    rawMin: dto.min,
    rawMax: dto.max,
    min: dto.min !== undefined ? fmtBound(dto.min) : undefined,
    max: dto.max !== undefined ? fmtBound(dto.max) : undefined,
    avg: dto.avg,
    std: dto.std,
    q25: dto.q25,
    q50: dto.q50,
    q75: dto.q75,
    histogram: dto.histogram,
    topValues: dto.top_values,
  };
}

function statToSummarizeRow(col: FieldDto, stat: NormalizedColStat, totalRows: number): SummarizeColumnRow {
  return {
    columnName: col.name,
    columnType: col.data_type,
    min: stat.rawMin ?? stat.min ?? null,
    max: stat.rawMax ?? stat.max ?? null,
    approxUnique: stat.distinct,
    avg: stat.avg ?? null,
    std: stat.std ?? null,
    q25: stat.q25 ?? null,
    q50: stat.q50 ?? null,
    q75: stat.q75 ?? null,
    count: totalRows,
    nullPercentage: stat.nullPct,
  };
}

function DistributionChart({
  col,
  stat,
  totalRows,
}: {
  col: FieldDto;
  stat: NormalizedColStat;
  totalRows: number;
}) {
  if (stat.histogram && stat.histogram.length > 0) {
    const maxCount = Math.max(1, ...stat.histogram.map((b) => b.count));
    const width = 100;
    const height = 28;
    const gap = 1.5;
    const barW = (width - gap * (stat.histogram.length - 1)) / stat.histogram.length;
    return (
      <svg
        className="col-sparkline"
        viewBox={`0 0 ${width} ${height}`}
        preserveAspectRatio="none"
        role="img"
        aria-label="Numeric distribution"
      >
        {stat.histogram.map((b, idx) => {
          const h = Math.max(2, (b.count / maxCount) * (height - 2));
          const x = idx * (barW + gap);
          const y = height - h;
          return (
            <rect
              key={idx}
              x={x}
              y={y}
              width={Math.max(1, barW)}
              height={h}
              rx={1}
              fill="var(--accent)"
              opacity={0.78}
            >
              <title>{`${fmtEdge(b.from)} – ${fmtEdge(b.to)}: ${fmtNum(b.count)} rows`}</title>
            </rect>
          );
        })}
      </svg>
    );
  }
  if (stat.topValues && stat.topValues.length > 0) {
    const maxPct = Math.max(1, ...stat.topValues.map((v) => v.pct));
    return (
      <div className="col-top-bars">
        {stat.topValues.slice(0, 4).map((v) => (
          <div key={v.label} className="col-top-row" title={`${v.label}: ${fmtNum(v.count)} (${v.pct.toFixed(1)}%)`}>
            <span className="col-top-label">{v.label || "(empty)"}</span>
            <span className="col-top-track">
              <span className="col-top-fill" style={{ width: `${Math.max(4, (v.pct / maxPct) * 100)}%` }} />
            </span>
            <span className="col-top-pct">{v.pct.toFixed(0)}%</span>
          </div>
        ))}
      </div>
    );
  }
  if (totalRows === 0) {
    return <div className="col-empty-dist">0 rows</div>;
  }
  if (stat.nonNull === 0) {
    return <div className="col-empty-dist">All NULL</div>;
  }

  const summaryRow = statToSummarizeRow(col, stat, totalRows);
  const constant = detectConstantColumn(summaryRow);
  if (constant) {
    const valText = constant.value !== null ? fmtBound(constant.value) : null;
    const label = valText !== null ? `constant ${valText}` : "constant";
    return (
      <div className="ts-const-dist" title={valText !== null ? `Constant value: ${constant.value}` : "Constant column"}>
        <span className="ts-const-label">{label}</span>
      </div>
    );
  }

  const geom = computeNumericBoxGeometry(summaryRow);
  if (geom) {
    const w = 120;
    const h = 18;
    const pad = 4;
    const innerW = w - pad * 2;
    const xOf = (pct: number) => pad + (pct / 100) * innerW;
    const x25 = xOf(geom.q25Pct);
    const x50 = xOf(geom.q50Pct);
    const x75 = xOf(geom.q75Pct);
    const boxX = Math.min(x25, x75);
    const boxW = Math.max(2, Math.abs(x75 - x25));
    const tooltip = [
      stat.min !== undefined ? `min ${stat.min}` : null,
      stat.q25 !== undefined ? `q25 ${fmtEdge(stat.q25)}` : null,
      stat.q50 !== undefined ? `median ${fmtEdge(stat.q50)}` : null,
      stat.q75 !== undefined ? `q75 ${fmtEdge(stat.q75)}` : null,
      stat.max !== undefined ? `max ${stat.max}` : null,
      stat.avg !== undefined ? `avg ${fmtEdge(stat.avg)}` : null,
    ]
      .filter(Boolean)
      .join(" · ");
    return (
      <svg
        className="ts-dist-svg"
        viewBox={`0 0 ${w} ${h}`}
        preserveAspectRatio="none"
        role="img"
        aria-label={`Numeric distribution for ${col.name}`}
      >
        <title>{tooltip}</title>
        <line x1={pad} y1={h / 2} x2={w - pad} y2={h / 2} stroke="var(--border-soft)" strokeWidth="1.5" />
        <line x1={pad} y1={4} x2={pad} y2={h - 4} stroke="var(--ink-muted)" strokeWidth="1.2" />
        <line x1={w - pad} y1={4} x2={w - pad} y2={h - 4} stroke="var(--ink-muted)" strokeWidth="1.2" />
        <rect
          x={boxX}
          y={3}
          width={boxW}
          height={h - 6}
          rx={2}
          fill="var(--accent)"
          fillOpacity={0.28}
          stroke="var(--accent)"
          strokeWidth="1.2"
        />
        <line x1={x50} y1={2} x2={x50} y2={h - 2} stroke="var(--accent)" strokeWidth="1.8" />
        {geom.avgPct !== null && <circle cx={xOf(geom.avgPct)} cy={h / 2} r={2.2} fill="var(--ink)" />}
      </svg>
    );
  }

  const ratio = stat.nonNull > 0 ? Math.max(0, Math.min(100, (stat.distinct / stat.nonNull) * 100)) : 0;
  const label =
    ratio >= 99
      ? "unique"
      : ratio >= 1
        ? `${ratio.toFixed(0)}% distinct`
        : ratio > 0
          ? "<1% distinct"
          : "0% distinct";
  return (
    <div
      className="ts-card-bar"
      title={`~${fmtNum(stat.distinct)} distinct of ${fmtNum(stat.nonNull)} non-null rows (${ratio.toFixed(1)}%)`}
    >
      <div className="ts-card-bar-track">
        <div className="ts-card-bar-fill" style={{ width: `${Math.max(4, ratio)}%` }} />
      </div>
      <span className="ts-card-bar-label">{label}</span>
    </div>
  );
}

export function ColumnStatsPanel({
  jobId,
  schema,
  rows,
  offset,
  totalRows,
  filters,
  onClose,
  variant = "sidebar",
}: {
  jobId: string;
  schema: FieldDto[];
  rows: unknown[][];
  offset: number;
  totalRows: number;
  filters?: ResultFilterSpec[];
  onClose?: () => void;
  variant?: "sidebar" | "full";
}) {
  const [query, setQuery] = useState("");
  const [serverStats, setServerStats] = useState<JobColumnStatsResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [fallbackError, setFallbackError] = useState(false);

  const filterKey = useMemo(() => JSON.stringify(filters ?? []), [filters]);
  const schemaKey = useMemo(
    () => JSON.stringify(schema.map((f) => [f.name, f.data_type])),
    [schema],
  );

  useEffect(() => {
    const controller = new AbortController();
    setServerStats(null);
    setLoading(true);
    setFallbackError(false);
    api
      .jobColumnStats(jobId, schema, controller.signal, filters)
      .then((res) => {
        if (!controller.signal.aborted) {
          setServerStats(res);
          setLoading(false);
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          setFallbackError(true);
          setLoading(false);
        }
      });
    return () => controller.abort();
  }, [jobId, filterKey, schemaKey]);

  const fallbackStats = useMemo(
    () => (serverStats ? [] : computeColumnStats(rows, schema)),
    [serverStats, rows, schema],
  );

  const stats: NormalizedColStat[] = useMemo(() => {
    if (serverStats) {
      return serverStats.columns.map(dtoToStat);
    }
    return fallbackStats;
  }, [serverStats, fallbackStats]);

  const effectiveTotalRows = serverStats ? serverStats.total_rows : rows.length;
  const needle = query.trim().toLowerCase();
  const items = useMemo(
    () =>
      schema
        .map((col, idx) => ({ col, idx, stat: stats[idx] }))
        .filter(({ col, stat }) => {
          if (!stat) return false;
          return !needle || col.name.toLowerCase().includes(needle) || col.data_type.toLowerCase().includes(needle);
        }),
    [schema, stats, needle],
  );

  const localCoversAll = rows.length >= totalRows;
  const scopeLabel = serverStats
    ? `${fmtNum(schema.length)} columns · all ${fmtNum(serverStats.total_rows)} rows`
    : loading && !localCoversAll
      ? `${fmtNum(schema.length)} columns · computing all ${fmtNum(totalRows)} rows…`
      : localCoversAll
        ? `${fmtNum(schema.length)} columns · all ${fmtNum(totalRows)} rows`
        : fallbackError
          ? `${fmtNum(schema.length)} columns · rows ${fmtNum(offset + 1)}–${fmtNum(offset + rows.length)} of ${fmtNum(totalRows)}`
          : `${fmtNum(schema.length)} columns · all ${fmtNum(totalRows)} rows`;

  return (
    <aside
      className={variant === "full" ? "col-panel col-panel-full" : "col-panel"}
      aria-label="Column details"
    >
      <div className="col-panel-head">
        <div>
          <div className="col-panel-title">Column Stats</div>
          <div className="col-panel-scope">{scopeLabel}</div>
        </div>
        {onClose && (
          <button className="icon-btn !h-6 !w-6" title="Close column details" onClick={onClose}>
            <X size={13} />
          </button>
        )}
      </div>
      {schema.length > 4 && (
        <div className="col-panel-filter">
          <input
            className="nb-input !h-7 !text-[12px]"
            placeholder="Filter columns..."
            aria-label="Filter columns"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
          />
        </div>
      )}
      <div className="col-panel-list">
        {loading && !serverStats && !localCoversAll ? (
          <div className="col-empty-dist py-3 text-center">Computing full-result column stats…</div>
        ) : (
          items.map(({ col, idx, stat }) => (
            <div key={`${idx}:${col.name}`} className="col-stat-card">
              <div className="col-stat-head">
                <span className="col-type-icon" aria-hidden="true">
                  {columnTypeGlyph(col.data_type)}
                </span>
                <span className="col-stat-name" title={col.name}>
                  {col.name}
                </span>
                <span className="col-stat-type">{col.data_type.toLowerCase()}</span>
              </div>
              <DistributionChart col={col} stat={stat} totalRows={effectiveTotalRows} />
              <div className="col-stat-meta">
                <span>
                  {fmtNum(stat.distinct)}
                  {stat.distinctCapped ? "+" : ""} unique
                </span>
                <span>{stat.nullPct.toFixed(0)}% null</span>
                {stat.min !== undefined && stat.max !== undefined && (
                  <span className="col-stat-range" title={`${stat.min} … ${stat.max}`}>
                    {stat.min} … {stat.max}
                    {stat.avg !== undefined
                      ? ` · avg ${stat.avg.toLocaleString(undefined, { minimumFractionDigits: 1, maximumFractionDigits: 1 })}`
                      : ""}
                  </span>
                )}
              </div>
            </div>
          ))
        )}
      </div>
    </aside>
  );
}
