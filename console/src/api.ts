import type {
  CatalogView,
  ClusterReloadResponse,
  ClusterResponse,
  HealthResponse,
  JobColumnStatsResponse,
  JobRecord,
  JobsListResponse,
  LocalFilesResponse,
  NotebookFileResponse,
  NotebookListResponse,
  PutWorkspaceResponse,
  ResultChunkResponse,
  ResultFilterSpec,
  ResultViewQuery,
  SourceVersionDriftDto,
  SourceVersionDto,
  StageExecutionMode,
  SqlLocation,
  TableMaintenanceReport,
  WorkerEntry,
  WorkerSlotsResponse,
  WorkspaceDocumentResponse,
  WorkspaceValidationResponse,
} from "./types";

const BEARER_KEY = "goose_console_bearer";
// Bound the raw body echoed in an error; a proxy can answer with a whole HTML page.
const MAX_ERROR_TEXT = 300;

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
  try {
    if (token) window.sessionStorage.setItem(BEARER_KEY, token);
    else window.sessionStorage.removeItem(BEARER_KEY);
  } catch {
    // Ignore restricted sessionStorage contexts.
  }
}

export function clearBearerToken(): void {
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
  getWorkspace(signal?: AbortSignal): Promise<WorkspaceDocumentResponse> {
    return requestJson("/api/v1/workspace", { signal });
  },
  putWorkspace(
    content: string,
    expectedEtag: string,
    options?: { dryRun?: boolean; signal?: AbortSignal },
  ): Promise<PutWorkspaceResponse> {
    const query = options?.dryRun ? "?dry_run=true" : "";
    return requestJson(`/api/v1/workspace${query}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ content, expected_etag: expectedEtag }),
      signal: options?.signal,
    });
  },
  tables(signal?: AbortSignal): Promise<CatalogView> {
    return requestJson("/api/v1/tables", { signal });
  },
  localFiles(signal?: AbortSignal): Promise<LocalFilesResponse> {
    return requestJson("/api/v1/local-files", { signal });
  },
  tableMaintenance(name: string, signal?: AbortSignal): Promise<TableMaintenanceReport> {
    return requestJson(`/api/v1/tables/${encodeURIComponent(name)}`, { signal });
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
  validateWorkspace(dsl: string, signal?: AbortSignal): Promise<WorkspaceValidationResponse> {
    return requestJson("/api/v1/workspaces/validate", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(dsl),
      signal,
    });
  },
  listNotebooks(signal?: AbortSignal): Promise<NotebookListResponse> {
    return requestJson("/api/v1/notebooks", { signal });
  },
  getNotebook(name: string, signal?: AbortSignal): Promise<NotebookFileResponse> {
    return requestJson(`/api/v1/notebooks/${encodeURIComponent(name)}`, { signal });
  },
  saveNotebook(
    name: string,
    content: string,
    signal?: AbortSignal,
    ifMatch?: string,
  ): Promise<{ name: string; etag: string; updated_at_ms: number; size_bytes: number }> {
    return requestJson(`/api/v1/notebooks/${encodeURIComponent(name)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json", ...(ifMatch != null && { "If-Match": ifMatch }) },
      body: JSON.stringify({ content }),
      signal,
    });
  },
  deleteNotebook(name: string, signal?: AbortSignal, ifMatch?: string): Promise<{ deleted: boolean; name: string }> {
    return requestJson(`/api/v1/notebooks/${encodeURIComponent(name)}`, {
      method: "DELETE",
      headers: ifMatch != null ? { "If-Match": ifMatch } : undefined,
      signal,
    });
  },
  checkNotebookVersions(
    body: { workspace?: string; versions: SourceVersionDto[] },
    signal?: AbortSignal,
  ): Promise<{ changed: SourceVersionDriftDto[] }> {
    return requestJson("/api/v1/notebooks/check-versions", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal,
    });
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
  jobResultView(
    jobId: string,
    offset: number,
    limit: number,
    view: ResultViewQuery,
    signal?: AbortSignal,
  ): Promise<ResultChunkResponse> {
    return requestJson(`/api/v1/jobs/${jobId}/results`, {
      method: "POST",
      headers: {
        Accept: "application/json",
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        offset,
        limit,
        sort: view.sort ?? undefined,
        filters: view.filters ?? [],
      }),
      signal,
    });
  },
  jobColumnStats(
    jobId: string,
    signal?: AbortSignal,
    filters?: ResultFilterSpec[],
  ): Promise<JobColumnStatsResponse> {
    return requestJson(`/api/v1/jobs/${jobId}/column-stats`, {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json" },
      body: JSON.stringify(filters?.length ? { filters } : {}),
      signal,
    });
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
  ): Promise<Blob> {
    const accept =
      format === "csv"
        ? "text/csv"
        : format === "tsv"
          ? "text/tab-separated-values"
          : format === "json"
            ? "application/json"
            : "application/x-ndjson";
    const hasView = Boolean(view && (view.sort || (view.filters && view.filters.length > 0)));
    const res = await fetch(`/api/v1/jobs/${jobId}/results`, {
      method: hasView ? "POST" : "GET",
      headers: authHeaders(
        hasView ? { Accept: accept, "Content-Type": "application/json" } : { Accept: accept },
      ),
      body: hasView
        ? JSON.stringify({
            sort: view?.sort ?? undefined,
            filters: view?.filters ?? [],
          })
        : undefined,
    });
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
  const [health, ready, tables, files, jobs, cluster] = await Promise.all([
    poll(api.healthz(signal)),
    poll(api.readyz(signal)),
    poll(api.tables(signal)),
    poll(api.localFiles(signal)),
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
  const hasPayload = [health, ready, tables, files, jobs, cluster].some((result) => result.ok);
  return { status, hasPayload, tables, files, jobs, cluster };
}
