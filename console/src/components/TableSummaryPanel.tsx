import {
  Check,
  Clock,
  Cloud,
  Code2,
  Copy,
  Database,
  HardDrive,
  Play,
  RefreshCw,
  ShieldAlert,
  Table2,
  X,
} from "lucide-react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api } from "../api";
import { fmtBytes, fmtMs, fmtNum, isTerminalJobState, quoteSingleIdent } from "../lib/format";
import {
  buildDescribeSql,
  buildFullScanEstimateSql,
  buildIcebergOptimizeSql,
  buildIcebergTimeTravelSql,
  buildPreviewSql,
  buildSummarizeSql,
  buildTableDefinitionSql,
  columnTypeGlyph,
  computeNumericBoxGeometry,
  detectConstantColumn,
  getCachedTableSummary,
  invalidateTableSummaryCache,
  isIcebergTarget,
  parseDescribeRows,
  parseSummarizeRows,
  quoteRelation,
  shouldAutoProfileTable,
  storageSchemeForTarget,
  tableSummaryCacheKey,
  updateCachedTableSummary,
  type DescribeColumnRow,
  type SummarizeColumnRow,
  type TableSummaryCacheEntry,
  type TableSummaryTarget,
} from "../lib/tableSummary";
import type { FieldDto, JobRecord } from "../types";
import { HighlightedSql } from "./ProfileDag";
import { ResultGrid } from "./ResultGrid";

type SummaryTab = "profile" | "preview" | "definition";

interface InFlightHandle {
  controller: AbortController;
  jobId: string | null;
}

interface TableSummaryPanelProps {
  target: TableSummaryTarget;
  workspace: string;
  authEpoch: number;
  widthPx: number;
  maxScanBytes?: number | null;
  readOnly?: boolean;
  onColumnsLoaded?: (fq: string, fields: FieldDto[]) => void;
  onQueryInEditor: (sql: string, label?: string) => void;
  onInsertColumn: (columnName: string) => void;
  onClose: () => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

export function formatSnapshotTime(
  timestampMs: number | null | undefined,
  fallbackText = "—",
  nowMs = Date.now(),
): string {
  if (timestampMs == null || !Number.isFinite(timestampMs)) return fallbackText || "—";
  const date = new Date(timestampMs);
  if (!Number.isFinite(date.getTime())) return fallbackText || "—";
  const timestamp = date.toISOString().slice(0, 19).replace("T", " ");
  const minutes = Math.floor((nowMs - timestampMs) / 60_000);
  let age = "just now";
  if (minutes >= 1440) age = `${Math.floor(minutes / 1440)}d ago`;
  else if (minutes >= 60) age = `${Math.floor(minutes / 60)}h ago`;
  else if (minutes >= 1) age = `${minutes}m ago`;
  return `${timestamp} UTC · ${age}`;
}

function fmtCompactNum(n: number | null): string {
  if (n === null || !Number.isFinite(n)) return "—";
  if (Number.isInteger(n)) return fmtNum(n);
  const abs = Math.abs(n);
  if (abs >= 1000) return n.toLocaleString(undefined, { maximumFractionDigits: 1 });
  if (abs >= 10) return n.toLocaleString(undefined, { maximumFractionDigits: 2 });
  return n.toLocaleString(undefined, { maximumFractionDigits: 3 });
}

function fmtBoundValue(raw: string | null): string {
  if (raw === null) return "NULL";
  if (/^-?\d+$/.test(raw)) {
    const n = Number(raw);
    if (Number.isSafeInteger(n)) return fmtNum(n);
  }
  if (/^-?\d+\.\d+$/.test(raw)) {
    const n = Number(raw);
    if (Number.isFinite(n)) return fmtCompactNum(n);
  }
  return raw;
}

function QuartileDistributionBar({ col }: { col: SummarizeColumnRow }) {
  const nullPct = col.nullPercentage ?? 0;
  if (col.count !== null && col.count > 0 && nullPct >= 99.95) {
    return <span className="ts-all-null">All NULL</span>;
  }

  const constant = detectConstantColumn(col);
  if (constant) {
    const valText = constant.value !== null ? fmtBoundValue(constant.value) : null;
    const constLabel = valText !== null ? `constant ${valText}` : "constant";
    const title = valText !== null ? `Constant value: ${constant.value}` : "Constant column";
    const w = 88;
    const h = 16;
    const pad = 4;
    return (
      <div className="ts-const-dist" title={title}>
        <svg
          className="ts-dist-svg ts-dist-svg-const"
          viewBox={`0 0 ${w} ${h}`}
          preserveAspectRatio="xMidYMid meet"
          role="img"
          aria-label={`Constant value for ${col.columnName}: ${valText ?? "single value"}`}
        >
          <title>{title}</title>
          <line x1={pad} y1={h / 2} x2={w - pad} y2={h / 2} stroke="var(--border-soft)" strokeWidth="1.5" />
          <circle cx={w / 2} cy={h / 2} r={3.2} fill="var(--accent)" />
        </svg>
        <span className="ts-const-label">{constLabel}</span>
      </div>
    );
  }

  const geom = computeNumericBoxGeometry(col);
  if (geom) {
    const w = 120;
    const h = 16;
    const pad = 4;
    const innerW = w - pad * 2;
    const xOf = (pct: number) => pad + (pct / 100) * innerW;
    const x25 = xOf(geom.q25Pct);
    const x50 = xOf(geom.q50Pct);
    const x75 = xOf(geom.q75Pct);
    const boxX = Math.min(x25, x75);
    const boxW = Math.max(2, Math.abs(x75 - x25));
    const tooltipParts = [
      `min ${fmtBoundValue(col.min)}`,
      col.q25 !== null ? `q25 ${fmtCompactNum(col.q25)}` : null,
      col.q50 !== null ? `median ${fmtCompactNum(col.q50)}` : null,
      col.q75 !== null ? `q75 ${fmtCompactNum(col.q75)}` : null,
      `max ${fmtBoundValue(col.max)}`,
      col.avg !== null ? `avg ${fmtCompactNum(col.avg)}` : null,
      col.std !== null ? `std ${fmtCompactNum(col.std)}` : null,
    ].filter(Boolean);
    return (
      <svg
        className="ts-dist-svg"
        viewBox={`0 0 ${w} ${h}`}
        preserveAspectRatio="none"
        role="img"
        aria-label={`Numeric distribution for ${col.columnName}`}
      >
        <title>{tooltipParts.join(" · ")}</title>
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
        {geom.avgPct !== null && (
          <circle cx={xOf(geom.avgPct)} cy={h / 2} r={2.2} fill="var(--ink)" />
        )}
      </svg>
    );
  }

  const ratio =
    col.count && col.count > 0 && col.approxUnique !== null
      ? Math.max(0, Math.min(100, (col.approxUnique / col.count) * 100))
      : null;

  if (ratio !== null) {
    const title = `~${fmtNum(col.approxUnique)} distinct of ${fmtNum(col.count)} rows (${ratio.toFixed(1)}% distinct ratio)`;
    const label =
      ratio >= 99
        ? "unique"
        : ratio >= 1
          ? `distinct ratio ${ratio.toFixed(0)}%`
          : ratio > 0
            ? "distinct ratio <1%"
            : "distinct ratio 0%";
    return (
      <div className="ts-card-bar" title={title}>
        <div className="ts-card-bar-track">
          <div className="ts-card-bar-fill" style={{ width: `${Math.max(4, ratio)}%` }} />
        </div>
        <span className="ts-card-bar-label">{label}</span>
      </div>
    );
  }

  return null;
}

export function TableSummaryPanel({
  target,
  workspace,
  authEpoch,
  widthPx,
  maxScanBytes,
  readOnly = false,
  onColumnsLoaded,
  onQueryInEditor,
  onInsertColumn,
  onClose,
  onToast,
}: TableSummaryPanelProps) {
  const [activeTab, setActiveTab] = useState<SummaryTab>("profile");
  const [colFilter, setColFilter] = useState("");
  const [copiedName, setCopiedName] = useState(false);
  const [copiedDdl, setCopiedDdl] = useState(false);
  const [refreshNonce, setRefreshNonce] = useState(0);
  const [manualProfileKey, setManualProfileKey] = useState<string | null>(null);

  const cacheKey = useMemo(
    () => tableSummaryCacheKey(target.fq, target.snapshotId, workspace),
    [target.fq, target.snapshotId, workspace],
  );

  const [entry, setEntry] = useState<TableSummaryCacheEntry | null>(() => getCachedTableSummary(cacheKey) ?? null);
  const [dryRunPending, setDryRunPending] = useState(false);
  const [summarizeLoading, setSummarizeLoading] = useState(false);
  const [summarizeError, setSummarizeError] = useState<string | null>(null);
  const [summarizeFromCache, setSummarizeFromCache] = useState(false);

  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewError, setPreviewError] = useState<string | null>(null);

  const [describeLoading, setDescribeLoading] = useState(false);
  const [propsLoading, setPropsLoading] = useState(false);
  const [icebergLoading, setIcebergLoading] = useState(false);

  const effectiveTarget = useMemo<TableSummaryTarget>(() => {
    const resolvedLocation =
      target.location ?? entry?.properties?.find((p) => p.key.toLowerCase() === "location")?.value ?? null;
    const resolvedRows = target.rows ?? entry?.estimatedRows ?? entry?.icebergStorage?.dataRecords ?? null;
    const resolvedBytes = target.bytes ?? entry?.estimatedBytes ?? entry?.icebergStorage?.dataBytes ?? null;
    return {
      ...target,
      location: resolvedLocation,
      rows: resolvedRows,
      bytes: resolvedBytes,
    };
  }, [target, entry?.properties, entry?.estimatedRows, entry?.estimatedBytes, entry?.icebergStorage]);

  const needsDryRunCheck = useMemo(() => {
    if (target.rows != null || target.bytes != null) return false;
    if (entry?.dryRunChecked || entry?.summarizeRows) return false;
    const kindLower = (target.format ?? target.kind).toLowerCase();
    if (
      kindLower === "sample" ||
      target.catalogName?.toLowerCase() === "sample" ||
      kindLower === "memory" ||
      kindLower === "temp"
    ) {
      return false;
    }
    return true;
  }, [target, entry?.dryRunChecked, entry?.summarizeRows]);

  const autoProfileDecision = useMemo(
    () => shouldAutoProfileTable(effectiveTarget, maxScanBytes),
    [effectiveTarget, maxScanBytes],
  );

  const inFlightRef = useRef<Map<string, InFlightHandle>>(new Map());
  const epochRef = useRef(0);

  const cancelSlot = useCallback((slot: string) => {
    const handle = inFlightRef.current.get(slot);
    if (!handle) return;
    inFlightRef.current.delete(slot);
    handle.controller.abort();
    if (handle.jobId !== null) {
      void api.cancelJob(handle.jobId).catch(() => {});
    }
  }, []);

  const cancelAllInFlight = useCallback(() => {
    for (const slot of Array.from(inFlightRef.current.keys())) {
      cancelSlot(slot);
    }
  }, [cancelSlot]);

  // Cancel everything on unmount.
  useEffect(() => {
    return () => {
      cancelAllInFlight();
    };
  }, [cancelAllInFlight]);

  // Reset transient state and cancel stale jobs when table/snapshot/auth changes.
  useEffect(() => {
    epochRef.current += 1;
    cancelAllInFlight();
    const cached = getCachedTableSummary(cacheKey) ?? null;
    setEntry(cached);
    setColFilter("");
    setSummarizeError(null);
    setPreviewError(null);
    setSummarizeLoading(false);
    setPreviewLoading(false);
    setDescribeLoading(false);
    setPropsLoading(false);
    setIcebergLoading(false);
    setDryRunPending(false);
    setSummarizeFromCache(Boolean(cached?.summarizeRows));
  }, [cacheKey, authEpoch, refreshNonce, cancelAllInFlight]);

  const runBackgroundQuery = useCallback(
    async (slot: string, sql: string): Promise<JobRecord | null> => {
      cancelSlot(slot);
      const controller = new AbortController();
      const handle: InFlightHandle = { controller, jobId: null };
      inFlightRef.current.set(slot, handle);
      const wsTrim = workspace.trim();

      try {
        let job = await api.submitJob(
          {
            sql,
            workspace: wsTrim ? wsTrim : undefined,
            wait_ms: 0,
            ephemeral: true,
          },
          controller.signal,
        );
        handle.jobId = job.job_id;
        if (controller.signal.aborted) {
          if (!isTerminalJobState(job.state)) {
            void api.cancelJob(job.job_id).catch(() => {});
          }
          return null;
        }
        while (!isTerminalJobState(job.state)) {
          job = await api.pollJob(job.job_id, 500, controller.signal);
          if (controller.signal.aborted) {
            if (!isTerminalJobState(job.state)) {
              void api.cancelJob(job.job_id).catch(() => {});
            }
            return null;
          }
        }
        // Clear jobId once terminal so cleanup doesn't cancel a finished job.
        handle.jobId = null;
        if (job.state.toUpperCase() === "FAILED") {
          throw new Error(job.error || "Background query failed.");
        }
        if (job.state.toUpperCase() === "CANCELLED") {
          return null;
        }
        return job;
      } finally {
        if (inFlightRef.current.get(slot) === handle) {
          inFlightRef.current.delete(slot);
        }
      }
    },
    [cancelSlot, workspace],
  );

  // 0. Lightweight dry-run scan estimate before auto-running full-table SUMMARIZE on external tables.
  useEffect(() => {
    if (!needsDryRunCheck || manualProfileKey === cacheKey) {
      setDryRunPending(false);
      return;
    }
    const myEpoch = epochRef.current;
    let active = true;
    setDryRunPending(true);
    const controller = new AbortController();
    inFlightRef.current.set("dry-run", { controller, jobId: null });

    void api
      .dryRunQuery(buildFullScanEstimateSql(target.fq, target.relationParts), workspace, controller.signal)
      .then((res) => {
        if (!active || epochRef.current !== myEpoch) return;
        const updated = updateCachedTableSummary(cacheKey, {
          estimatedBytes: res.estimated_scan_bytes,
          estimatedRows: res.estimated_rows,
          dryRunChecked: true,
        });
        setEntry(updated);
      })
      .catch(() => {
        if (!active || epochRef.current !== myEpoch) return;
        const updated = updateCachedTableSummary(cacheKey, { dryRunChecked: true });
        setEntry(updated);
      })
      .finally(() => {
        if (active && epochRef.current === myEpoch) {
          setDryRunPending(false);
        }
      });

    return () => {
      active = false;
      cancelSlot("dry-run");
    };
  }, [needsDryRunCheck, manualProfileKey, cacheKey, target.fq, target.relationParts, workspace, cancelSlot]);

  // 1. Auto-run SUMMARIZE for small tables, or run on demand when user clicks "Run full profile".
  const shouldRunSummarize =
    manualProfileKey === cacheKey || (!needsDryRunCheck && !dryRunPending && autoProfileDecision.auto);

  useEffect(() => {
    const cached = getCachedTableSummary(cacheKey);
    if (cached?.summarizeRows) {
      setEntry(cached);
      setSummarizeFromCache(true);
      return;
    }

    if (!shouldRunSummarize) {
      setSummarizeLoading(false);
      return;
    }

    const myEpoch = epochRef.current;
    let active = true;
    setSummarizeLoading(true);
    setSummarizeError(null);
    setSummarizeFromCache(false);

    void (async () => {
      try {
        const job = await runBackgroundQuery("summarize", buildSummarizeSql(target.fq, target.relationParts));
        if (!active || epochRef.current !== myEpoch || !job) return;
        const limit = Math.max(500, job.total_rows || 0);
        const controller = new AbortController();
        inFlightRef.current.set("summarize-rows", { controller, jobId: null });
        const chunk = await api.jobResultRows(job.job_id, 0, limit, controller.signal);
        if (!active || epochRef.current !== myEpoch) return;
        const parsed = parseSummarizeRows(job.schema, chunk.rows);
        const updated = updateCachedTableSummary(cacheKey, {
          summarizeRows: parsed.columns,
          summarizeRowCount: parsed.rowCount,
          summarizeWallMs: job.wall_ms,
          summarizeRanAtMs: job.finished_at_ms ?? Date.now(),
        });
        setEntry(updated);
      } catch (err) {
        if (!active || epochRef.current !== myEpoch) return;
        if (err instanceof DOMException && err.name === "AbortError") return;
        const msg = err instanceof Error ? err.message : String(err);
        setSummarizeError(msg);
      } finally {
        if (active && epochRef.current === myEpoch) {
          setSummarizeLoading(false);
        }
      }
    })();

    return () => {
      active = false;
      cancelSlot("summarize");
      cancelSlot("summarize-rows");
    };
  }, [cacheKey, target.fq, target.relationParts, refreshNonce, authEpoch, shouldRunSummarize, runBackgroundQuery, cancelSlot]);

  // 2. Lazily execute SELECT * LIMIT 100 when Preview tab is opened (cached per table/snapshot).
  useEffect(() => {
    if (activeTab !== "preview") return;
    const cached = getCachedTableSummary(cacheKey);
    if (cached?.previewJob) {
      setEntry(cached);
      return;
    }

    const myEpoch = epochRef.current;
    let active = true;
    setPreviewLoading(true);
    setPreviewError(null);

    void (async () => {
      try {
        const job = await runBackgroundQuery("preview", buildPreviewSql(target.fq, 100, target.relationParts));
        if (!active || epochRef.current !== myEpoch || !job) return;
        const updated = updateCachedTableSummary(cacheKey, {
          previewJob: job,
          previewRanAtMs: job.finished_at_ms ?? Date.now(),
        });
        setEntry(updated);
      } catch (err) {
        if (!active || epochRef.current !== myEpoch) return;
        if (err instanceof DOMException && err.name === "AbortError") return;
        const msg = err instanceof Error ? err.message : String(err);
        setPreviewError(msg);
      } finally {
        if (active && epochRef.current === myEpoch) {
          setPreviewLoading(false);
        }
      }
    })();

    return () => {
      active = false;
      cancelSlot("preview");
    };
  }, [activeTab, cacheKey, target.fq, target.relationParts, refreshNonce, authEpoch, runBackgroundQuery, cancelSlot]);

  // 3. Lazily enrich Definition tab via ephemeral SQL queries:
  //    - DESCRIBE / system.columns when column schema isn't cached yet
  //    - system.table_properties for format-neutral table properties
  //    - iceberg_snapshots + iceberg_files ONLY when format === "iceberg"
  const isIceberg = isIcebergTarget(target);

  useEffect(() => {
    if (activeTab !== "definition") return;
    const cached = getCachedTableSummary(cacheKey);
    const needsDescribe =
      target.fields.length === 0 &&
      !(cached?.previewJob?.schema?.length) &&
      !cached?.describedFields;
    const needsProps = Boolean(target.catalogName && target.tableName) && !cached?.propertiesLoaded;
    const needsIceberg =
      isIceberg &&
      cached?.icebergStorage === undefined &&
      !cached?.icebergStorageUnavailable;

    if (!needsDescribe && !needsProps && !needsIceberg) return;

    const myEpoch = epochRef.current;
    let active = true;
    const wsTrim = workspace.trim();

    if (needsDescribe) {
      setDescribeLoading(true);
      const controller = new AbortController();
      inFlightRef.current.set("describe", { controller, jobId: null });
      void (async () => {
        try {
          const res = await api.query(
            {
              sql: buildDescribeSql(target.fq, target.relationParts),
              ...(wsTrim ? { workspace: wsTrim } : {}),
              ephemeral: true,
            },
            controller.signal,
          );
          if (!active || epochRef.current !== myEpoch) return;
          const schema = res.columns.map((name, i) => ({
            name,
            data_type: res.types[i] ?? "VARCHAR",
            nullable: true,
          }));
          const fields = parseDescribeRows(schema, res.rows);
          const updated = updateCachedTableSummary(cacheKey, { describedFields: fields });
          setEntry(updated);
          onColumnsLoaded?.(
            target.fq,
            fields.map((f) => ({ name: f.name, data_type: f.dataType, nullable: f.nullable })),
          );
        } catch {
          if (!active || epochRef.current !== myEpoch) return;
          if (target.catalogName && target.tableName) {
            try {
              const sysCols = await api.tableColumns(
                target.catalogName,
                target.schemaName ?? "default",
                target.tableName,
                wsTrim || undefined,
                controller.signal,
              );
              if (!active || epochRef.current !== myEpoch || sysCols.length === 0) return;
              const fields: DescribeColumnRow[] = sysCols.map((c) => ({
                name: c.name,
                dataType: c.data_type,
                nullable: c.nullable,
                partitionKey: false,
              }));
              const updated = updateCachedTableSummary(cacheKey, { describedFields: fields });
              setEntry(updated);
              onColumnsLoaded?.(target.fq, sysCols);
            } catch {
              // Non-fatal: Definition falls back to SUMMARIZE columns cleanly.
            }
          }
        } finally {
          if (active && epochRef.current === myEpoch) {
            setDescribeLoading(false);
          }
        }
      })();
    }

    if (needsProps && target.catalogName && target.tableName) {
      setPropsLoading(true);
      const controller = new AbortController();
      inFlightRef.current.set("properties", { controller, jobId: null });
      void api
        .tableProperties(
          target.catalogName,
          target.schemaName ?? "default",
          target.tableName,
          wsTrim || undefined,
          controller.signal,
        )
        .then((properties) => {
          if (!active || epochRef.current !== myEpoch) return;
          const updated = updateCachedTableSummary(cacheKey, {
            properties,
            propertiesLoaded: true,
          });
          setEntry(updated);
        })
        .catch(() => {
          if (!active || epochRef.current !== myEpoch) return;
          const updated = updateCachedTableSummary(cacheKey, {
            properties: [],
            propertiesLoaded: true,
          });
          setEntry(updated);
        })
        .finally(() => {
          if (active && epochRef.current === myEpoch) {
            setPropsLoading(false);
          }
        });
    }

    if (needsIceberg) {
      setIcebergLoading(true);
      const controller = new AbortController();
      inFlightRef.current.set("iceberg", { controller, jobId: null });
      void api
        .icebergStorageSummary(target.fq, wsTrim || undefined, controller.signal)
        .then((summary) => {
          if (!active || epochRef.current !== myEpoch) return;
          const updated = updateCachedTableSummary(cacheKey, { icebergStorage: summary });
          setEntry(updated);
        })
        .catch(() => {
          if (!active || epochRef.current !== myEpoch) return;
          const updated = updateCachedTableSummary(cacheKey, {
            icebergStorage: null,
            icebergStorageUnavailable: true,
          });
          setEntry(updated);
        })
        .finally(() => {
          if (active && epochRef.current === myEpoch) {
            setIcebergLoading(false);
          }
        });
    }

    return () => {
      active = false;
      cancelSlot("describe");
      cancelSlot("properties");
      cancelSlot("iceberg");
    };
  }, [
    activeTab,
    cacheKey,
    isIceberg,
    target.fq,
    target.relationParts,
    target.fields.length,
    target.catalogName,
    target.schemaName,
    target.tableName,
    workspace,
    refreshNonce,
    authEpoch,
    onColumnsLoaded,
    cancelSlot,
  ]);

  const storage = useMemo(() => storageSchemeForTarget(effectiveTarget), [effectiveTarget]);

  const schemaFields = useMemo<DescribeColumnRow[]>(() => {
    const partSet = new Set(target.partitionBy);
    if (target.fields.length > 0) {
      return target.fields.map((f) => ({
        name: f.name,
        dataType: f.data_type,
        nullable: f.nullable,
        partitionKey: partSet.has(f.name),
      }));
    }
    if (entry?.describedFields && entry.describedFields.length > 0) {
      return entry.describedFields;
    }
    if (entry?.previewJob && entry.previewJob.schema.length > 0) {
      return entry.previewJob.schema.map((f) => ({
        name: f.name,
        dataType: f.data_type,
        nullable: f.nullable,
        partitionKey: partSet.has(f.name),
      }));
    }
    if (entry?.summarizeRows && entry.summarizeRows.length > 0) {
      return entry.summarizeRows.map((c) => ({
        name: c.columnName,
        dataType: c.columnType,
        nullable: (c.nullPercentage ?? 0) > 0,
        partitionKey: partSet.has(c.columnName),
      }));
    }
    return [];
  }, [target.fields, target.partitionBy, entry]);

  const exactRowCount = entry?.summarizeRowCount ?? entry?.icebergStorage?.dataRecords ?? null;
  const displayRowsLabel =
    exactRowCount !== null
      ? `${fmtNum(exactRowCount)} rows`
      : effectiveTarget.rows != null
        ? `~${fmtNum(effectiveTarget.rows)} rows`
        : summarizeLoading || dryRunPending
          ? "Counting…"
          : "— rows";

  const colCount =
    entry?.summarizeRows?.length ??
    (schemaFields.length > 0 ? schemaFields.length : null);

  const displayBytes = effectiveTarget.bytes ?? null;

  const filteredProfileCols = useMemo(() => {
    const rows = entry?.summarizeRows ?? [];
    const needle = colFilter.trim().toLowerCase();
    if (!needle) return rows;
    return rows.filter(
      (c) => c.columnName.toLowerCase().includes(needle) || c.columnType.toLowerCase().includes(needle),
    );
  }, [entry?.summarizeRows, colFilter]);

  const filteredSchemaFields = useMemo(() => {
    const needle = colFilter.trim().toLowerCase();
    if (!needle) return schemaFields;
    return schemaFields.filter(
      (f) => f.name.toLowerCase().includes(needle) || f.dataType.toLowerCase().includes(needle),
    );
  }, [schemaFields, colFilter]);

  const isAutoProfileSkipped =
    !entry?.summarizeRows &&
    !summarizeLoading &&
    !dryRunPending &&
    !summarizeError &&
    !shouldRunSummarize;

  const handleRunFullProfile = () => {
    setSummarizeError(null);
    setManualProfileKey(cacheKey);
  };

  const definitionSql = useMemo(
    () => buildTableDefinitionSql(effectiveTarget, schemaFields, entry?.properties),
    [effectiveTarget, schemaFields, entry?.properties],
  );

  const copyWithFeedback = (text: string, setCopied: (v: boolean) => void, message: string) => {
    navigator.clipboard.writeText(text).then(
      () => {
        setCopied(true);
        onToast(message);
        window.setTimeout(() => setCopied(false), 1500);
      },
      () => onToast("Copy unavailable", "warn"),
    );
  };

  const handleCopyName = () => {
    const text = quoteRelation(target.fq, target.relationParts);
    copyWithFeedback(text, setCopiedName, `Copied ${text}`);
  };

  const handleCopyDdl = () => {
    copyWithFeedback(definitionSql, setCopiedDdl, "Copied table definition SQL");
  };

  const handleRefresh = () => {
    const hadProfile = Boolean(entry?.summarizeRows) || manualProfileKey === cacheKey;
    invalidateTableSummaryCache(cacheKey);
    cancelAllInFlight();
    setEntry(null);
    setSummarizeError(null);
    setPreviewError(null);
    setSummarizeFromCache(false);
    if (hadProfile && !autoProfileDecision.auto) {
      setManualProfileKey(cacheKey);
    }
    setRefreshNonce((n) => n + 1);
  };

  const handleQueryInEditor = () => {
    onQueryInEditor(buildPreviewSql(target.fq, 100, target.relationParts), target.fq);
  };

  const icebergStorage = isIceberg ? (entry?.icebergStorage ?? null) : null;
  const tableProps = entry?.properties ?? [];
  const currentSnapshotId = target.snapshotId ?? icebergStorage?.snapshots[0]?.snapshotId ?? null;

  return (
    <aside
      id="table-summary-panel"
      className="nb-card table-summary-panel h-full shrink-0"
      style={{ width: widthPx }}
      aria-label={`Table summary for ${target.fq}`}
      onKeyDown={(e) => {
        if (e.key === "Escape") {
          e.stopPropagation();
          onClose();
        }
      }}
    >
      {/* Header */}
      <div className="ts-header">
        <div className="ts-header-top">
          <div className="flex min-w-0 items-center gap-2">
            <Table2 size={15} className="shrink-0" style={{ color: "var(--accent)" }} />
            <div className="min-w-0">
              <div className="ts-table-name" title={target.fq}>
                {target.name}
              </div>
              <div className="ts-table-ns" title={target.namespace}>
                {target.namespace}
              </div>
            </div>
          </div>
          <div className="flex shrink-0 items-center gap-1">
            <button
              id="btn-table-query-editor"
              className="soft-btn soft-btn-outlined !h-7 !px-2 !text-[11.5px]"
              title={`Load SELECT query for ${target.fq} into SQL editor`}
              onClick={handleQueryInEditor}
            >
              <Code2 size={12} />
              Query in editor
            </button>
            <button
              className="icon-btn !h-7 !w-7"
              title={`Copy ${quoteRelation(target.fq, target.relationParts)}`}
              aria-label="Copy table name"
              onClick={handleCopyName}
            >
              {copiedName ? <Check size={13} style={{ color: "var(--ok)" }} /> : <Copy size={13} />}
            </button>
            <button
              className="icon-btn !h-7 !w-7"
              title="Refresh table summary and preview"
              aria-label="Refresh table summary"
              onClick={handleRefresh}
            >
              <RefreshCw size={13} className={summarizeLoading || previewLoading ? "animate-spin" : ""} />
            </button>
            <button
              id="btn-table-summary-close"
              className="icon-btn !h-7 !w-7"
              title="Close table summary (Esc)"
              aria-label="Close table summary"
              onClick={onClose}
            >
              <X size={14} />
            </button>
          </div>
        </div>

        {/* Metadata & Row/Column Metrics Strip */}
        <div className="ts-meta-strip">
          <span
            className="pill !py-0 !text-[10px]"
            title={target.location ?? target.paths[0] ?? `${storage.scheme} storage`}
          >
            {storage.remote ? (
              <Cloud size={10} />
            ) : storage.scheme === "Sample" ? (
              <Database size={10} />
            ) : (
              <HardDrive size={10} />
            )}
            {storage.scheme}
          </span>
          {target.kind.toLowerCase() !== storage.scheme.toLowerCase() && (
            <span
              className={`pill !py-0 !text-[10px] ${
                target.kind === "iceberg" ? "info" : target.kind === "goose" ? "accent" : ""
              }`}
            >
              {target.kind === "iceberg" && target.formatVersion
                ? `ICEBERG v${target.formatVersion}`
                : target.kind.toUpperCase()}
            </span>
          )}
          <span className="ts-metric-sep" aria-hidden="true">
            ·
          </span>
          <span className="ts-metric-strong" data-testid="table-summary-row-count">
            {displayRowsLabel}
          </span>
          {colCount !== null && (
            <>
              <span className="ts-metric-sep" aria-hidden="true">
                ·
              </span>
              <span className="ts-metric">{fmtNum(colCount)} cols</span>
            </>
          )}
          {displayBytes !== null && (
            <>
              <span className="ts-metric-sep" aria-hidden="true">
                ·
              </span>
              <span className="ts-metric">{fmtBytes(displayBytes)}</span>
            </>
          )}
          {currentSnapshotId != null && (
            <span className="pill !ml-auto !py-0 !text-[10px]" title={`Iceberg snapshot ${currentSnapshotId}`}>
              snap #{currentSnapshotId}
            </span>
          )}
        </div>
      </div>

      {/* Sub-navigation Tabs */}
      <div className="ts-tabs" role="tablist" aria-label="Table summary views">
        <button
          role="tab"
          aria-selected={activeTab === "profile"}
          className={`tab-btn ${activeTab === "profile" ? "active" : ""}`}
          onClick={() => setActiveTab("profile")}
        >
          Column Profile
          {colCount !== null && <span className="ts-tab-count">{colCount}</span>}
        </button>
        <button
          role="tab"
          aria-selected={activeTab === "preview"}
          className={`tab-btn ${activeTab === "preview" ? "active" : ""}`}
          onClick={() => setActiveTab("preview")}
        >
          Preview
          <span className="ts-tab-count">100</span>
        </button>
        <button
          role="tab"
          aria-selected={activeTab === "definition"}
          className={`tab-btn ${activeTab === "definition" ? "active" : ""}`}
          onClick={() => setActiveTab("definition")}
        >
          Definition
        </button>
      </div>

      {/* Body */}
      <div className="ts-body">
        {activeTab === "profile" && (
          <div className="flex min-h-0 flex-1 flex-col">
            <div className="ts-subbar">
              <input
                className="nb-input !h-7 !text-[12px]"
                placeholder="Filter columns by name or type..."
                aria-label="Filter profiled columns"
                value={colFilter}
                onChange={(e) => setColFilter(e.target.value)}
              />
              <div className="flex shrink-0 items-center gap-1.5 text-[11px]" style={{ color: "var(--ink-3)" }}>
                {entry?.summarizeWallMs != null && (
                  <span className="mono">{fmtMs(entry.summarizeWallMs)}</span>
                )}
                {summarizeFromCache && entry?.summarizeRows && (
                  <span className="pill !py-0 !text-[9.5px]">Cached</span>
                )}
              </div>
            </div>

            {isAutoProfileSkipped ? (
              <div className="ts-profile-list">
                <div className="ts-guard-banner" role="status" data-testid="table-summary-large-guard">
                  <div className="ts-guard-head">
                    <ShieldAlert size={15} className="shrink-0" style={{ color: "var(--warn-text)" }} />
                    <div className="min-w-0 flex-1">
                      <div className="ts-guard-title">{autoProfileDecision.reason}</div>
                      <div className="ts-guard-desc">
                        Catalog metadata shown below without scanning table data.
                      </div>
                    </div>
                  </div>
                  <div className="ts-guard-actions">
                    <button
                      id="btn-run-full-profile"
                      className="nb-btn nb-btn-ink !h-7 !px-3 !text-[11.5px]"
                      onClick={handleRunFullProfile}
                    >
                      <Play size={11} />
                      Run full profile
                    </button>
                  </div>
                </div>
                {filteredSchemaFields.length > 0 ? (
                  filteredSchemaFields.map((f) => (
                    <div key={f.name} className="ts-col-row ts-col-row-catalog">
                      <div className="ts-col-top">
                        <span className="col-type-icon shrink-0" aria-hidden="true">
                          {columnTypeGlyph(f.dataType)}
                        </span>
                        <button
                          className="ts-col-name-btn"
                          title={`Click to insert ${quoteSingleIdent(f.name)} at cursor`}
                          onClick={() => onInsertColumn(f.name)}
                        >
                          {f.name}
                        </button>
                        <span className="ts-col-type" title={f.dataType}>
                          {f.dataType.toLowerCase()}
                        </span>
                        <div className="ts-col-badges">
                          {f.partitionKey && (
                            <span className="pill info !py-0 !text-[9.5px]">PART</span>
                          )}
                          <span className={`pill !py-0 !text-[10px] ${f.nullable ? "" : "ok"}`}>
                            {f.nullable ? "nullable" : "not null"}
                          </span>
                        </div>
                      </div>
                    </div>
                  ))
                ) : (
                  <div className="ts-empty-state">
                    <div className="text-[12px]" style={{ color: "var(--ink-3)" }}>
                      {colFilter.trim()
                        ? "No columns match filter."
                        : "No catalog column metadata available yet — click Run full profile or open Definition."}
                    </div>
                  </div>
                )}
              </div>
            ) : (summarizeLoading || dryRunPending) && !entry?.summarizeRows ? (
              <div className="ts-empty-state">
                <RefreshCw size={15} className="animate-spin" style={{ color: "var(--accent)" }} />
                <div className="text-[12.5px] font-semibold" style={{ color: "var(--ink-2)" }}>
                  Profiling {target.fq}…
                </div>
                <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                  Running <code>SUMMARIZE</code> in background — your SQL editor is untouched.
                </div>
              </div>
            ) : summarizeError && !entry?.summarizeRows ? (
              <div className="p-3">
                <div className="statement-fail-card !m-0" role="alert">
                  <div className="statement-fail-card-title">Could not profile table</div>
                  <div className="statement-fail-card-msg">{summarizeError}</div>
                  <div className="pt-1">
                    <button className="soft-btn soft-btn-outlined !h-7 !text-[12px]" onClick={handleRefresh}>
                      Retry
                    </button>
                  </div>
                </div>
              </div>
            ) : (
              <div className="ts-profile-list">
                {filteredProfileCols.length === 0 ? (
                  <div className="ts-empty-state">
                    <div className="text-[12px]" style={{ color: "var(--ink-3)" }}>
                      {colFilter.trim() ? "No columns match filter." : "No column profile rows returned."}
                    </div>
                  </div>
                ) : (
                  filteredProfileCols.map((col) => {
                    const nullPct = col.nullPercentage ?? 0;
                    const nonNullPct = Math.max(0, Math.min(100, 100 - nullPct));
                    const hasNulls = nullPct > 0.01;
                    const minLabel = fmtBoundValue(col.min);
                    const maxLabel = fmtBoundValue(col.max);
                    const hasRange = col.min !== null || col.max !== null;
                    const constant = detectConstantColumn(col);
                    return (
                      <div key={col.columnName} className="ts-col-row">
                        <div className="ts-col-top">
                          <span className="col-type-icon shrink-0" aria-hidden="true">
                            {columnTypeGlyph(col.columnType)}
                          </span>
                          <button
                            className="ts-col-name-btn"
                            title={`Click to insert ${quoteSingleIdent(col.columnName)} at cursor`}
                            onClick={() => onInsertColumn(col.columnName)}
                          >
                            {col.columnName}
                          </button>
                          <span className="ts-col-type" title={col.columnType}>
                            {col.columnType.toLowerCase()}
                          </span>
                          <div className="ts-col-badges">
                            {col.approxUnique !== null && (
                              <span
                                className="ts-col-distinct"
                                title={`Approx. ${fmtNum(col.approxUnique)} distinct values`}
                              >
                                ~{fmtNum(col.approxUnique)} dist.
                              </span>
                            )}
                            <span
                              className={`ts-col-null ${hasNulls ? "has-nulls" : ""}`}
                              title={`${nullPct.toFixed(2)}% null`}
                            >
                              <span className="ts-null-bar" aria-hidden="true">
                                <span
                                  className="ts-null-fill"
                                  style={{ width: `${nonNullPct}%` }}
                                />
                              </span>
                              {nullPct.toFixed(nullPct > 0 && nullPct < 1 ? 1 : 0)}% null
                            </span>
                          </div>
                        </div>

                        <div className="ts-col-bottom">
                          <div
                            className="ts-col-range"
                            title={
                              constant
                                ? constant.value !== null
                                  ? `Constant value: ${constant.value}`
                                  : "Constant column"
                                : hasRange
                                  ? `Min: ${col.min ?? "NULL"}\nMax: ${col.max ?? "NULL"}`
                                  : undefined
                            }
                          >
                            {constant ? (
                              <span>{constant.value !== null ? fmtBoundValue(constant.value) : "—"}</span>
                            ) : hasRange ? (
                              <>
                                <span>{minLabel}</span>
                                <span className="ts-range-sep">…</span>
                                <span>{maxLabel}</span>
                              </>
                            ) : (
                              <span style={{ color: "var(--ink-muted)" }}>—</span>
                            )}
                          </div>
                          <div className="ts-col-dist">
                            <QuartileDistributionBar col={col} />
                            {!constant && col.avg !== null && (
                              <span
                                className="ts-col-avg"
                                title={
                                  col.std !== null
                                    ? `Mean: ${fmtCompactNum(col.avg)} · Std: ${fmtCompactNum(col.std)}`
                                    : `Mean: ${fmtCompactNum(col.avg)}`
                                }
                              >
                                avg {fmtCompactNum(col.avg)}
                              </span>
                            )}
                          </div>
                        </div>
                      </div>
                    );
                  })
                )}
              </div>
            )}
          </div>
        )}

        {activeTab === "preview" && (
          <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
            {previewLoading && !entry?.previewJob ? (
              <div className="ts-empty-state">
                <RefreshCw size={15} className="animate-spin" style={{ color: "var(--accent)" }} />
                <div className="text-[12.5px] font-semibold" style={{ color: "var(--ink-2)" }}>
                  Loading 100-row preview…
                </div>
                <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                  Running <code>SELECT * FROM {quoteRelation(target.fq, target.relationParts)} LIMIT 100</code>
                </div>
              </div>
            ) : previewError && !entry?.previewJob ? (
              <div className="p-3">
                <div className="statement-fail-card !m-0" role="alert">
                  <div className="statement-fail-card-title">Preview failed</div>
                  <div className="statement-fail-card-msg">{previewError}</div>
                  <div className="pt-1">
                    <button className="soft-btn soft-btn-outlined !h-7 !text-[12px]" onClick={handleRefresh}>
                      Retry
                    </button>
                  </div>
                </div>
              </div>
            ) : entry?.previewJob ? (
              <ResultGrid
                key={`${cacheKey}:${entry.previewJob.job_id}`}
                job={entry.previewJob}
                runTitle="Preview"
                ranAtMs={entry.previewRanAtMs}
                stackedHeaders
                toast={onToast}
              />
            ) : null}
          </div>
        )}

        {activeTab === "definition" && (
          <div className="ts-def-scroll">
            {/* Table Metadata Block */}
            <div className="ts-section">
              <div className="ts-section-title">Metadata</div>
              <dl className="ts-kv-grid">
                <div>
                  <dt>Relation</dt>
                  <dd className="mono">{target.fq}</dd>
                </div>
                {target.catalogName && (
                  <div>
                    <dt>Catalog</dt>
                    <dd className="mono">{target.catalogName}</dd>
                  </div>
                )}
                {target.schemaName && (
                  <div>
                    <dt>Schema</dt>
                    <dd className="mono">{target.schemaName}</dd>
                  </div>
                )}
                {target.tableType && (
                  <div>
                    <dt>Type</dt>
                    <dd className="mono">{target.tableType}</dd>
                  </div>
                )}
                <div>
                  <dt>Format</dt>
                  <dd className="mono">
                    {(target.format ?? target.kind).toUpperCase()}
                    {target.formatVersion != null ? ` v${target.formatVersion}` : ""}
                  </dd>
                </div>
                <div>
                  <dt>Access</dt>
                  <dd className="mono">{target.readOnly ? "Read-only" : "Read-write"}</dd>
                </div>
                <div>
                  <dt>Rows</dt>
                  <dd className="mono">{displayRowsLabel}</dd>
                </div>
                {displayBytes !== null && (
                  <div>
                    <dt>Size</dt>
                    <dd className="mono">{fmtBytes(displayBytes)}</dd>
                  </div>
                )}
                {isIceberg && currentSnapshotId != null && (
                  <div>
                    <dt>Snapshot</dt>
                    <dd className="mono">#{currentSnapshotId}</dd>
                  </div>
                )}
                {effectiveTarget.location && (
                  <div className="ts-kv-wide">
                    <dt>Location</dt>
                    <dd className="mono break-all">{effectiveTarget.location}</dd>
                  </div>
                )}
                {target.partitionBy.length > 0 && (
                  <div className="ts-kv-wide">
                    <dt>Partitioned by</dt>
                    <dd className="flex flex-wrap gap-1">
                      {target.partitionBy.map((pk) => (
                        <span key={pk} className="pill !py-0">
                          {pk}
                        </span>
                      ))}
                    </dd>
                  </div>
                )}
              </dl>
            </div>

            {/* Table Properties from system.table_properties (when non-empty) */}
            {(propsLoading || tableProps.length > 0) && (
              <div className="ts-section">
                <div className="flex items-center justify-between">
                  <span className="ts-section-title">
                    Table Properties {tableProps.length > 0 ? `(${tableProps.length})` : ""}
                  </span>
                  {propsLoading && (
                    <span className="text-[11px]" style={{ color: "var(--ink-3)" }}>
                      Loading…
                    </span>
                  )}
                </div>
                {tableProps.length > 0 && (
                  <div className="overflow-hidden rounded" style={{ border: "1px solid var(--border-soft)" }}>
                    <table className="goose-table ts-schema-table">
                      <thead>
                        <tr>
                          <th>Key</th>
                          <th>Value</th>
                        </tr>
                      </thead>
                      <tbody>
                        {tableProps.map((prop) => (
                          <tr key={prop.key}>
                            <td className="mono text-[11.5px] font-semibold">{prop.key}</td>
                            <td className="mono break-all text-[11.5px]" style={{ color: "var(--ink-2)" }}>
                              {prop.value}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>
            )}

            {/* Schema Table */}
            <div className="ts-section">
              <div className="flex items-center justify-between">
                <span className="ts-section-title">
                  Schema {schemaFields.length > 0 ? `(${schemaFields.length} columns)` : ""}
                </span>
                {describeLoading && (
                  <span className="text-[11px]" style={{ color: "var(--ink-3)" }}>
                    Describing…
                  </span>
                )}
              </div>
              {schemaFields.length > 0 ? (
                <div className="overflow-hidden rounded" style={{ border: "1px solid var(--border-soft)" }}>
                  <table className="goose-table ts-schema-table">
                    <thead>
                      <tr>
                        <th>Column</th>
                        <th>Type</th>
                        <th>Nullable</th>
                      </tr>
                    </thead>
                    <tbody>
                      {schemaFields.map((f) => (
                        <tr key={f.name}>
                          <td>
                            <button
                              className="ts-col-name-btn"
                              title={`Click to insert ${quoteSingleIdent(f.name)} at cursor`}
                              onClick={() => onInsertColumn(f.name)}
                            >
                              {f.name}
                            </button>
                            {f.partitionKey && (
                              <span className="pill info ml-1.5 !py-0 !text-[9px]">PART</span>
                            )}
                          </td>
                          <td className="mono text-[11.5px]" style={{ color: "var(--syn-fn)" }}>
                            {f.dataType}
                          </td>
                          <td>
                            <span className={`pill !py-0 !text-[10px] ${f.nullable ? "" : "ok"}`}>
                              {f.nullable ? "nullable" : "not null"}
                            </span>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <div className="text-[12px]" style={{ color: "var(--ink-3)" }}>
                  {describeLoading ? "Loading schema…" : "Schema metadata unavailable."}
                </div>
              )}
            </div>

            {/* Formatted DDL Definition */}
            <div className="ts-section">
              <div className="flex items-center justify-between gap-2">
                <span className="ts-section-title">Definition (SQL)</span>
                <button className="soft-btn !h-6 !px-2 !text-[11px]" onClick={handleCopyDdl}>
                  {copiedDdl ? <Check size={11} style={{ color: "var(--ok)" }} /> : <Copy size={11} />}
                  {copiedDdl ? "Copied" : "Copy DDL"}
                </button>
              </div>
              <HighlightedSql sql={definitionSql} wrap={false} className="ts-ddl-pre" />
            </div>

            {/* Format-integration Storage & Iceberg Snapshot Summary (ONLY for format === "iceberg") */}
            {isIceberg && icebergLoading && (
              <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                Loading Iceberg storage &amp; snapshot metadata…
              </div>
            )}
            {isIceberg && icebergStorage && (
              <div className="ts-section">
                <div className="flex items-center justify-between gap-2">
                  <span className="ts-section-title">Storage &amp; Snapshots</span>
                  <div className="flex items-center gap-1.5">
                    <button
                      className="soft-btn soft-btn-outlined !h-5 !px-1.5 !text-[10px]"
                      disabled={readOnly || Boolean(target.readOnly)}
                      title={
                        readOnly || target.readOnly
                          ? "Disabled in read-only mode"
                          : "Load OPTIMIZE TABLE statement into editor"
                      }
                      onClick={() =>
                        onQueryInEditor(
                          buildIcebergOptimizeSql(target.fq, target.relationParts),
                          `optimize ${target.fq}`,
                        )
                      }
                    >
                      Optimize
                    </button>
                    <span className={`pill !py-0 !text-[10px] ${icebergStorage.compactionRecommended ? "warn" : "ok"}`}>
                      {icebergStorage.compactionRecommended ? "Compaction suggested" : "Healthy"}
                    </span>
                  </div>
                </div>
                <div className="grid grid-cols-3 gap-2 text-[11.5px]">
                  <div className="rounded p-2" style={{ background: "var(--surface-subtle)" }}>
                    <div className="text-[10px]" style={{ color: "var(--ink-3)" }}>
                      Data Files
                    </div>
                    <div className="mono font-bold">
                      {fmtNum(icebergStorage.dataFiles)}
                      {icebergStorage.smallFiles > 0 ? ` (${icebergStorage.smallFiles} small)` : ""}
                    </div>
                  </div>
                  <div className="rounded p-2" style={{ background: "var(--surface-subtle)" }}>
                    <div className="text-[10px]" style={{ color: "var(--ink-3)" }}>
                      Avg File
                    </div>
                    <div className="mono font-bold">{fmtBytes(icebergStorage.avgFileBytes)}</div>
                  </div>
                  <div className="rounded p-2" style={{ background: "var(--surface-subtle)" }}>
                    <div className="text-[10px]" style={{ color: "var(--ink-3)" }}>
                      Delete Files
                    </div>
                    <div className="mono font-bold">{fmtNum(icebergStorage.deleteFiles)}</div>
                  </div>
                </div>
                {icebergStorage.snapshots.length > 0 && (
                  <div
                    className="flex max-h-[180px] flex-col divide-y overflow-y-auto rounded text-[11px]"
                    style={{ border: "1px solid var(--border-soft)", borderColor: "var(--border-faint)" }}
                  >
                    {icebergStorage.snapshots.slice(0, 12).map((snap, idx) => {
                      const isCurrent = idx === 0;
                      const { operation: summaryOp, ...properties } = snap.summary ?? {};
                      const operation = snap.operation ?? summaryOp ?? null;
                      const entries = Object.entries(properties);
                      return (
                        <div
                          key={snap.snapshotId}
                          className="grid grid-cols-[1fr_auto] items-center gap-x-2 gap-y-1 px-2.5 py-1.5"
                        >
                          <div className="flex min-w-0 flex-wrap items-center gap-1.5">
                            <span className="mono font-semibold" style={{ color: "var(--ink)" }}>
                              #{snap.snapshotId}
                            </span>
                            {isCurrent && <span className="pill ok !py-0 !text-[9px]">CURRENT</span>}
                            {operation && <span className="pill !py-0 !text-[9px]">{operation}</span>}
                          </div>
                          <div className="row-span-2">
                            <button
                              className="soft-btn soft-btn-outlined !h-5 !px-1.5 !text-[10px]"
                              title={`Query snapshot ${snap.snapshotId} in SQL editor`}
                              onClick={() =>
                                onQueryInEditor(
                                  buildIcebergTimeTravelSql(target.fq, snap.snapshotId, 100, target.relationParts),
                                  `${target.fq} @ #${snap.snapshotId}`,
                                )
                              }
                            >
                              <Clock size={10} />
                              Query
                            </button>
                          </div>
                          <span className="mono text-[10px]" style={{ color: "var(--ink-3)" }}>
                            {formatSnapshotTime(snap.timestampMs, snap.committedAt)}
                          </span>
                          {entries.length > 0 && (
                            <details className="col-span-2 min-w-0">
                              <summary className="cursor-pointer">Summary ({entries.length})</summary>
                              <dl className="grid grid-cols-2 gap-x-2 break-all">
                                {entries.map(([key, value]) => (
                                  <div key={key} className="contents">
                                    <dt style={{ color: "var(--ink-3)" }}>{key}</dt>
                                    <dd className="mono">{value}</dd>
                                  </div>
                                ))}
                              </dl>
                            </details>
                          )}
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>
            )}
          </div>
        )}
      </div>
    </aside>
  );
}
