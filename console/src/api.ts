import { isTerminalJobState } from "./lib/format.ts";
import {
  buildColumnStatsQuery,
  buildResultViewQuery,
  hasActiveResultView,
  RESULT_INPUT_ALIAS,
  summarizeRowsToJobColumnStats,
  type BuiltResultQuery,
} from "./lib/resultQuery.ts";
import {
  buildIcebergFilesSummarySql,
  buildIcebergSnapshotsSql,
  buildSystemColumnsSql,
  buildTablePropertiesSql,
  CATALOG_DISCOVERY_SQL,
  parseCatalogDiscoveryRows,
  parseIcebergFilesSummaryRows,
  parseIcebergSnapshotsRows,
  parseSystemColumnsRows,
  parseTablePropertiesRows,
  type IcebergStorageSummary,
  type TablePropertyRow,
} from "./lib/tableSummary.ts";
import type {
  CatalogView,
  ClusterReloadResponse,
  ClusterResponse,
  DryRunQueryResponse,
  FieldDto,
  HealthResponse,
  JobColumnStatsResponse,
  JobRecord,
  JobsListResponse,
  QueryResponse,
  ResultChunkResponse,
  ResultFilterSpec,
  ResultViewQuery,
  StageExecutionMode,
  SqlLocation,
  WorkerEntry,
  WorkerSlotsResponse,
} from "./types";

const BEARER_KEY = "goose_console_bearer";
// Bound the raw body echoed in an error; a proxy can answer with a whole HTML page.
const MAX_ERROR_TEXT = 300;
const MAX_DERIVED_CACHE_ENTRIES = 16;

const derivedViewCache = new Map<string, JobRecord>();
const columnStatsCache = new Map<string, JobColumnStatsResponse>();

function setBoundedCache<V>(cache: Map<string, V>, key: string, value: V): void {
  cache.delete(key);
  cache.set(key, value);
  while (cache.size > MAX_DERIVED_CACHE_ENTRIES) {
    const oldest = cache.keys().next().value;
    if (oldest === undefined) break;
    cache.delete(oldest);
  }
}

export function clearResultQueryCache(): void {
  derivedViewCache.clear();
  columnStatsCache.clear();
}

export class ApiError extends Error {
  readonly status: number;
  readonly code?: string;
  readonly location?: SqlLocation;
  constructor(status: number, message: string, code?: string, location?: SqlLocation) {
    super(message);
    this.status = status;
    this.code = code;
    this.location = location;
  }
}

export function getBearerToken(): string {
  try {
    return window.sessionStorage.getItem(BEARER_KEY) ?? "";
  } catch {
    return "";
  }
}

export function setBearerToken(token: string): void {
  clearResultQueryCache();
  try {
    if (token) window.sessionStorage.setItem(BEARER_KEY, token);
    else window.sessionStorage.removeItem(BEARER_KEY);
  } catch {
    // Ignore restricted sessionStorage contexts.
  }
}

export function clearBearerToken(): void {
  clearResultQueryCache();
  try {
    window.sessionStorage.removeItem(BEARER_KEY);
  } catch {
    // Ignore.
  }
}

export function isValidBearerAscii(token: string): boolean {
  return /^[!-~]+$/.test(token);
}

let onUnauthorizedHandler: (() => void) | null = null;
export function registerUnauthorizedHandler(fn: () => void): void {
  onUnauthorizedHandler = fn;
}

function authHeaders(extra?: Record<string, string>, tokenOverride?: string): Record<string, string> {
  const headers: Record<string, string> = { ...extra };
  const tok = tokenOverride !== undefined ? tokenOverride : getBearerToken();
  if (tok) headers["Authorization"] = `Bearer ${tok}`;
  return headers;
}

// For older coordinators, read large IDs from the original JSON token before
// a rounded number can be displayed or used to target a worker registration.
function preserveId(key: string, value: unknown, context?: { source?: string }) {
  if (typeof value === "number" && !Number.isSafeInteger(value) &&
      /^(attempt|distributed_execution_id|instance_id|generation)$/.test(key)) {
    return context?.source ?? "ID unavailable";
  }
  return value;
}

function parseJsonObject(text: string): Record<string, unknown> | null {
  try {
    if (!text) return null;
    const legacyIds = /"(attempt|distributed_execution_id|instance_id|generation)"\s*:\s*\d{16}/.test(text);
    const parsed: unknown = JSON.parse(text, legacyIds ? preserveId : undefined);
    return parsed !== null && typeof parsed === "object" ? (parsed as Record<string, unknown>) : null;
  } catch {
    return null;
  }
}

/** Build the error for a non-2xx response from its JSON detail, else a bounded excerpt of its body. */
export function errorFromResponse(status: number, text: string): ApiError {
  const parsed = parseJsonObject(text);
  const excerpt = text.trim();
  const nested =
    parsed && parsed.error && typeof parsed.error === "object"
      ? (parsed.error as Record<string, unknown>)
      : null;
  const msg =
    (nested && typeof nested.message === "string" && nested.message) ||
    (parsed && typeof parsed.error === "string" && parsed.error) ||
    (excerpt.length > MAX_ERROR_TEXT ? `${excerpt.slice(0, MAX_ERROR_TEXT)}…` : excerpt) ||
    `HTTP ${status}`;
  const code =
    (nested && typeof nested.code === "string" ? nested.code : undefined) ??
    (parsed && typeof parsed.error_code === "string" ? parsed.error_code : undefined);
  const location = (nested?.sql_location ?? parsed?.sql_location) as SqlLocation | undefined;
  return new ApiError(status, msg, code, location);
}

async function requestJson<T>(
  url: string,
  init: RequestInit & { tokenOverride?: string; suppressAuthPrompt?: boolean } = {},
): Promise<T> {
  const { tokenOverride, suppressAuthPrompt, headers, ...rest } = init;
  const merged = authHeaders(headers as Record<string, string> | undefined, tokenOverride);
  const res = await fetch(url, { ...rest, headers: merged });
  const text = await res.text();
  if (res.status === 401 && !suppressAuthPrompt && !url.startsWith("/api/v1/internal/")) {
    onUnauthorizedHandler?.();
  }
  if (!res.ok) throw errorFromResponse(res.status, text);
  const parsed = parseJsonObject(text);
  // A proxy or static host can answer 200 with HTML; surface that here instead of handing
  // callers a null record that fails later as a property access on null.
  if (parsed === null && text.trim()) {
    throw new ApiError(res.status, `Expected a JSON response from ${url} (HTTP ${res.status})`);
  }
  return parsed as T;
}

async function runDerivedResultJob(
  sourceJobId: string,
  sql: string,
  params: Record<string, unknown>,
  signal?: AbortSignal,
): Promise<JobRecord> {
  const payload: Parameters<typeof api.submitJob>[0] = {
    sql,
    inputs: { [RESULT_INPUT_ALIAS]: sourceJobId },
    wait_ms: 5000,
    ephemeral: true,
    ...(Object.keys(params).length > 0 ? { params } : {}),
  };
  let job = await api.submitJob(payload, signal);
  while (!isTerminalJobState(job.state)) {
    if (signal?.aborted) {
      void api.cancelJob(job.job_id).catch(() => {});
      throw new DOMException("Aborted", "AbortError");
    }
    try {
      job = await api.pollJob(job.job_id, 500, signal);
    } catch (err) {
      if (signal?.aborted) {
        void api.cancelJob(job.job_id).catch(() => {});
      }
      throw err;
    }
  }
  if (signal?.aborted) {
    throw new DOMException("Aborted", "AbortError");
  }
  if (job.state.toUpperCase() === "FAILED") {
    const code = job.error_code ?? undefined;
    const status =
      code === "invalid_sql" || code === "invalid_request" || code === "type_mismatch"
        ? 400
        : code === "expired"
          ? 410
          : code === "access_denied"
            ? 403
            : 500;
    throw new ApiError(status, job.error || "Query failed", code, job.sql_location ?? undefined);
  }
  if (job.state.toUpperCase() === "CANCELLED") {
    throw new DOMException("Aborted", "AbortError");
  }
  return job;
}

function resultViewCacheKey(jobId: string, built: BuiltResultQuery): string {
  return `${jobId}::${built.sql}::${JSON.stringify(built.params)}`;
}

function buildValidatedResultView(schema: FieldDto[], view: ResultViewQuery): BuiltResultQuery {
  try {
    return buildResultViewQuery(schema, view);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    throw new ApiError(400, message, "invalid_request");
  }
}

async function materializeResultView(
  jobId: string,
  built: BuiltResultQuery,
  signal?: AbortSignal,
): Promise<JobRecord> {
  const cacheKey = resultViewCacheKey(jobId, built);
  const cached = derivedViewCache.get(cacheKey);
  if (cached) {
    // Refresh LRU order.
    setBoundedCache(derivedViewCache, cacheKey, cached);
    return cached;
  }
  const job = await runDerivedResultJob(jobId, built.sql, built.params, signal);
  setBoundedCache(derivedViewCache, cacheKey, job);
  return job;
}

async function fetchMaterializedPage(
  viewJob: JobRecord,
  offset: number,
  limit: number,
  signal?: AbortSignal,
): Promise<ResultChunkResponse> {
  if (viewJob.total_rows === 0) {
    return {
      chunk_index: 0,
      chunk_count: 0,
      row_count: 0,
      total_rows: 0,
      rows: [],
    };
  }
  const clampedLimit = Math.max(0, Math.min(limit, Math.max(0, viewJob.total_rows - offset)));
  if (clampedLimit === 0) {
    return {
      chunk_index: 0,
      chunk_count: viewJob.result?.chunk_count ?? 1,
      row_count: 0,
      total_rows: viewJob.total_rows,
      rows: [],
    };
  }
  const chunk = await api.jobResultRows(viewJob.job_id, offset, clampedLimit, signal);
  return { ...chunk, total_rows: viewJob.total_rows };
}

export const api = {
  healthz(signal?: AbortSignal): Promise<HealthResponse> {
    return requestJson("/healthz", { signal, suppressAuthPrompt: true });
  },
  readyz(signal?: AbortSignal): Promise<HealthResponse> {
    return requestJson("/readyz", { signal, suppressAuthPrompt: true });
  },
  verifyToken(token: string): Promise<JobsListResponse> {
    return requestJson("/api/v1/jobs?limit=0", { tokenOverride: token, suppressAuthPrompt: true });
  },
  cluster(signal?: AbortSignal): Promise<ClusterResponse> {
    return requestJson("/api/v1/cluster", { signal });
  },
  reloadCluster(signal?: AbortSignal): Promise<ClusterReloadResponse> {
    return requestJson("/api/v1/cluster/reload", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}",
      signal,
    });
  },
  async query(
    body: {
      sql: string;
      workspace?: string;
      max_rows?: number;
      wait_ms?: number;
      ephemeral?: boolean;
      params?: Record<string, unknown>;
    },
    signal?: AbortSignal,
    collectLimit = 25_000,
  ): Promise<QueryResponse> {
    const res = await fetch("/api/v1/query", {
      method: "POST",
      headers: authHeaders({ "Content-Type": "application/json", Accept: "application/json" }),
      body: JSON.stringify(body),
      signal,
    });
    const text = await res.text();
    if (res.status === 401) {
      onUnauthorizedHandler?.();
    }
    if (!res.ok) throw errorFromResponse(res.status, text);
    const parsed = parseJsonObject(text);
    if (parsed === null && text.trim()) {
      throw new ApiError(res.status, `Expected a JSON response from /api/v1/query (HTTP ${res.status})`);
    }
    const payload = (parsed ?? {}) as Partial<QueryResponse>;
    const jobId = String(payload.job_id ?? "");
    if (res.status === 202 || (payload.state && !isTerminalJobState(payload.state))) {
      let job = await api.pollJob(jobId, 500, signal);
      while (!isTerminalJobState(job.state)) {
        if (signal?.aborted) {
          void api.cancelJob(job.job_id).catch(() => {});
          throw new DOMException("Aborted", "AbortError");
        }
        job = await api.pollJob(job.job_id, 500, signal);
      }
      if (job.state.toUpperCase() === "FAILED") {
        const code = job.error_code ?? undefined;
        throw new ApiError(400, job.error || "Query failed", code, job.sql_location ?? undefined);
      }
      if (job.state.toUpperCase() === "CANCELLED") {
        throw new DOMException("Aborted", "AbortError");
      }
      const targetRows = Math.min(job.total_rows || 0, collectLimit);
      const rows: unknown[][] = [];
      while (rows.length < targetRows) {
        const page = await api.jobResultRows(
          job.job_id,
          rows.length,
          Math.min(2048, targetRows - rows.length),
          signal,
        );
        if (!page.rows || page.rows.length === 0) break;
        rows.push(...page.rows);
      }
      return {
        job_id: job.job_id,
        state: job.state,
        columns: (job.schema ?? []).map((f) => f.name),
        types: (job.schema ?? []).map((f) => f.data_type),
        rows,
        truncated: (job.total_rows || 0) > rows.length,
      };
    }

    const rows = Array.isArray(payload.rows) ? [...payload.rows] : [];
    const totalRows = payload.stats?.total_rows ?? rows.length;
    const targetRows = Math.min(totalRows, collectLimit);
    if (payload.truncated && jobId) {
      while (rows.length < targetRows) {
        const page = await api.jobResultRows(
          jobId,
          rows.length,
          Math.min(2048, targetRows - rows.length),
          signal,
        );
        if (!page.rows || page.rows.length === 0) break;
        rows.push(...page.rows);
      }
    }
    return {
      job_id: jobId,
      state: payload.state ?? "SUCCEEDED",
      columns: Array.isArray(payload.columns) ? payload.columns : [],
      types: Array.isArray(payload.types) ? payload.types : [],
      stats: payload.stats,
      rows,
      truncated: totalRows > rows.length,
    };
  },
  dryRunQuery(sql: string, workspace?: string, signal?: AbortSignal): Promise<DryRunQueryResponse> {
    const trimmedWs = workspace?.trim();
    return requestJson("/api/v1/query", {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify({
        sql,
        dry_run: true,
        ...(trimmedWs ? { workspace: trimmedWs } : {}),
      }),
      signal,
    });
  },
  async catalog(signal?: AbortSignal): Promise<CatalogView> {
    const res = await api.query(
      {
        sql: CATALOG_DISCOVERY_SQL,
        ephemeral: true,
        max_rows: 4096,
      },
      signal,
    );
    return parseCatalogDiscoveryRows(res.columns, res.rows);
  },
  async tableColumns(
    catalogName: string,
    schemaName: string,
    tableName: string,
    workspace?: string,
    signal?: AbortSignal,
  ): Promise<FieldDto[]> {
    const trimmedWs = workspace?.trim();
    const res = await api.query(
      {
        sql: buildSystemColumnsSql(catalogName, schemaName, tableName),
        ephemeral: true,
        ...(trimmedWs ? { workspace: trimmedWs } : {}),
      },
      signal,
    );
    return parseSystemColumnsRows(res.columns, res.rows);
  },
  async tableProperties(
    catalogName: string,
    schemaName: string,
    tableName: string,
    workspace?: string,
    signal?: AbortSignal,
  ): Promise<TablePropertyRow[]> {
    const trimmedWs = workspace?.trim();
    const res = await api.query(
      {
        sql: buildTablePropertiesSql(catalogName, schemaName, tableName),
        ephemeral: true,
        ...(trimmedWs ? { workspace: trimmedWs } : {}),
      },
      signal,
    );
    return parseTablePropertiesRows(res.columns, res.rows);
  },
  async icebergStorageSummary(
    fq: string,
    workspace?: string,
    signal?: AbortSignal,
  ): Promise<IcebergStorageSummary> {
    const trimmedWs = workspace?.trim();
    const [snapsRes, filesRes] = await Promise.all([
      api.query(
        {
          sql: buildIcebergSnapshotsSql(fq, 12),
          ephemeral: true,
          ...(trimmedWs ? { workspace: trimmedWs } : {}),
        },
        signal,
      ),
      api.query(
        {
          sql: buildIcebergFilesSummarySql(fq),
          ephemeral: true,
          ...(trimmedWs ? { workspace: trimmedWs } : {}),
        },
        signal,
      ),
    ]);
    const filesSummary = parseIcebergFilesSummaryRows(filesRes.columns, filesRes.rows);
    const snapshots = parseIcebergSnapshotsRows(snapsRes.columns, snapsRes.rows);
    return {
      ...filesSummary,
      snapshots,
    };
  },
  jobs(limit = 1000, signal?: AbortSignal, cursor?: string): Promise<JobsListResponse> {
    return requestJson(`/api/v1/jobs?limit=${limit}${cursor ? "&cursor=" + encodeURIComponent(cursor) : ""}`, { signal });
  },
  submitJob(
    body: {
      sql: string;
      workspace?: string;
      wait_ms?: number;
      params?: Record<string, unknown>;
      stage_execution_mode?: StageExecutionMode;
      limits?: {
        timeout_ms?: number;
        memory_limit?: number;
        max_scan_bytes?: number;
        max_inflight_reads?: number;
      };
      inputs?: Record<string, string>;
      ephemeral?: boolean;
    },
    signal?: AbortSignal,
  ): Promise<JobRecord> {
    return requestJson("/api/v1/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal,
    });
  },
  pollJob(jobId: string, waitMs = 1000, signal?: AbortSignal): Promise<JobRecord> {
    return requestJson(`/api/v1/jobs/${jobId}?wait_ms=${waitMs}`, { signal });
  },
  cancelJob(jobId: string): Promise<JobRecord> {
    return requestJson(`/api/v1/jobs/${jobId}`, { method: "DELETE" });
  },
  async jobProfile(jobId: string, redacted = false, signal?: AbortSignal): Promise<string> {
    const query = redacted ? "?redacted=true" : "";
    const res = await fetch(`/api/v1/jobs/${jobId}/profile${query}`, {
      headers: authHeaders({ Accept: "application/x-ndjson" }),
      signal,
    });
    if (res.status === 401) {
      onUnauthorizedHandler?.();
    }
    const text = await res.text();
    if (!res.ok) throw errorFromResponse(res.status, text);
    return text;
  },
  jobResultRows(
    jobId: string,
    offset: number,
    limit: number,
    signal?: AbortSignal,
  ): Promise<ResultChunkResponse> {
    return requestJson(`/api/v1/jobs/${jobId}/results?offset=${offset}&limit=${limit}`, {
      headers: { Accept: "application/json" },
      signal,
    });
  },
  async jobResultView(
    jobId: string,
    schema: FieldDto[],
    offset: number,
    limit: number,
    view: ResultViewQuery,
    signal?: AbortSignal,
  ): Promise<ResultChunkResponse> {
    if (!hasActiveResultView(view)) {
      return api.jobResultRows(jobId, offset, limit, signal);
    }
    const built = buildValidatedResultView(schema, view);
    const viewJob = await materializeResultView(jobId, built, signal);
    try {
      return await fetchMaterializedPage(viewJob, offset, limit, signal);
    } catch (err) {
      // Derived view job may have been evicted while scrolling; re-materialize once.
      if (err instanceof ApiError && err.status === 410) {
        derivedViewCache.delete(resultViewCacheKey(jobId, built));
        const fresh = await materializeResultView(jobId, built, signal);
        return await fetchMaterializedPage(fresh, offset, limit, signal);
      }
      throw err;
    }
  },
  async jobColumnStats(
    jobId: string,
    schema: FieldDto[],
    signal?: AbortSignal,
    filters?: ResultFilterSpec[],
  ): Promise<JobColumnStatsResponse> {
    if (schema.length === 0) {
      return { total_rows: 0, columns: [] };
    }
    const built = buildColumnStatsQuery(schema, filters);
    const cacheKey = `${jobId}::${built.sql}::${JSON.stringify(built.params)}`;
    const cached = columnStatsCache.get(cacheKey);
    if (cached) {
      setBoundedCache(columnStatsCache, cacheKey, cached);
      return cached;
    }
    const statsJob = await runDerivedResultJob(jobId, built.sql, built.params, signal);
    const limit = Math.max(500, statsJob.total_rows || schema.length);
    const chunk = await api.jobResultRows(statsJob.job_id, 0, limit, signal);
    const parsed = summarizeRowsToJobColumnStats(statsJob.schema, chunk.rows, schema);
    setBoundedCache(columnStatsCache, cacheKey, parsed);
    return parsed;
  },
  jobResultChunk(
    jobId: string,
    chunk: number,
    limit: number,
    signal?: AbortSignal,
  ): Promise<ResultChunkResponse> {
    return requestJson(`/api/v1/jobs/${jobId}/results?chunk=${chunk}&limit=${limit}`, {
      headers: { Accept: "application/json" },
      signal,
    });
  },
  async exportJobResults(
    jobId: string,
    format: "csv" | "tsv" | "jsonl" | "json",
    view?: ResultViewQuery | null,
    schema?: FieldDto[],
  ): Promise<Blob> {
    const accept =
      format === "csv"
        ? "text/csv"
        : format === "tsv"
          ? "text/tab-separated-values"
          : format === "json"
            ? "application/json"
            : "application/x-ndjson";
    const fetchExport = async (targetJobId: string) =>
      fetch(`/api/v1/jobs/${targetJobId}/results`, {
        method: "GET",
        headers: authHeaders({ Accept: accept }),
      });

    if (!hasActiveResultView(view)) {
      const res = await fetchExport(jobId);
      if (res.status === 401) onUnauthorizedHandler?.();
      if (!res.ok) throw errorFromResponse(res.status, await res.text());
      return res.blob();
    }

    if (!schema || schema.length === 0) {
      throw new ApiError(400, "Result schema is required to export a filtered or sorted view");
    }
    const built = buildValidatedResultView(schema, view);
    const viewJob = await materializeResultView(jobId, built);
    let res = await fetchExport(viewJob.job_id);
    if (res.status === 410) {
      derivedViewCache.delete(resultViewCacheKey(jobId, built));
      const fresh = await materializeResultView(jobId, built);
      res = await fetchExport(fresh.job_id);
    }
    if (res.status === 401) onUnauthorizedHandler?.();
    if (!res.ok) throw errorFromResponse(res.status, await res.text());
    return res.blob();
  },
  drainWorker({ worker_id, generation }: Pick<WorkerEntry, "worker_id" | "generation">): Promise<WorkerEntry> {
    if ((typeof generation === "number" && !Number.isSafeInteger(generation)) || !/^\d+$/.test(String(generation))) {
      throw new Error("Refresh the worker list to get its current registration.");
    }
    return requestJson(`/api/v1/workers/${encodeURIComponent(worker_id)}`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ state: "draining", generation: String(generation) }),
    });
  },
  workerSlots(workerId: string, after?: number, signal?: AbortSignal): Promise<WorkerSlotsResponse> {
    const cursor = after === undefined ? "" : `?after=${after}`;
    return requestJson(`/api/v1/workers/${encodeURIComponent(workerId)}${cursor}`, { signal });
  },
};

export type CoordinatorStatus = "Connecting..." | "Ready" | "Draining" | "Unreachable" | "Not ready";

async function poll<T>(request: Promise<T>) {
  try {
    const data = await request;
    if (data != null) return { ok: true, data } as const;
    return { ok: false, status: null } as const;
  } catch (err) {
    return { ok: false, status: err instanceof ApiError ? err.status : 0 } as const;
  }
}

export async function pollConsole(signal: AbortSignal) {
  const [health, ready, tables, jobs, cluster] = await Promise.all([
    poll(api.healthz(signal)),
    poll(api.readyz(signal)),
    poll(api.catalog(signal)),
    poll(api.jobs(200, signal)),
    poll(api.cluster(signal)),
  ]);

  // A draining coordinator still answers health checks successfully.
  let status: CoordinatorStatus = "Not ready";
  if (health.data?.draining || ready.data?.draining || (health.ok && ready.status === 503)) {
    status = "Draining";
  } else if (health.status === 0 || ready.status === 0) {
    status = "Unreachable";
  } else if (health.data?.status === "ok" && ready.data?.status === "ok") {
    status = "Ready";
  }
  const hasPayload = [health, ready, tables, jobs, cluster].some((result) => result.ok);
  return { status, hasPayload, tables, jobs, cluster };
}
