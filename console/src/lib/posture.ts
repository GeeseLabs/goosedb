import type { SandboxPosture } from "../types";

export function getConsoleCapabilities(sandbox?: SandboxPosture | null) {
  // The cluster endpoint may be unavailable to callers without cluster:admin.
  const canMutate = sandbox?.read_only !== true;
  return {
    canMutate,
    canDrainWorkers: canMutate,
    canEditNotebooks: canMutate && sandbox?.notebooks_enabled !== false,
    canOverrideWorkspace: canMutate,
    canEditServerWorkspace: canMutate,
    jobStoreTierLabel: sandbox?.job_store_tier ?? "unknown",
  };
}

export function canReloadCluster(
  _sandbox?: SandboxPosture | null,
  adminForbidden = false,
): boolean {
  return !adminForbidden;
}

export function formatErrorGuidance(
  errorCode?: string | null,
  sandbox?: SandboxPosture | null,
): string | null {
  switch (errorCode) {
    case "timeout": {
      const hint = "Query exceeded its execution deadline. Narrow the scan/filters or raise Limits → Timeout (ms).";
      return sandbox?.default_timeout_ms
        ? `${hint} Server ceiling: ${sandbox.default_timeout_ms} ms.`
        : hint;
    }
    case "memory_limit_exceeded":
      return sandbox?.job_store_tier === "memory"
        ? "Result or query exceeded the in-memory limit. Add LIMIT / aggregate in SQL, or configure --scratch-dir / --state-uri on the server."
        : "Query exceeded its memory budget. Add LIMIT, reduce high-cardinality grouping, or raise the memory limit.";
    case "access_denied":
      return sandbox?.read_only
        ? "Blocked by server read-only mode. Only read-only SELECT/EXPLAIN queries are permitted."
        : "Insufficient scope, read-only mount, or role restriction for this operation.";
    case "quota_exceeded":
      return "Concurrent query quota reached. Wait for an active query to finish and retry.";
    default:
      return null;
  }
}
