import type { JobRecord, WriteOrigin } from "../types";

export interface JobOriginBadge {
  kind: "adhoc" | "managed" | "override";
  label: string;
  tone: "" | "accent" | "info" | "warn";
  modelHint: string | null;
}

/**
 * Extracts a GooseFlow model/table hint from `idempotency_key` formatted as `gf:<table>:...`.
 */
export function parseGooseFlowModelHint(idempotencyKey?: string | null): string | null {
  if (!idempotencyKey) return null;
  const trimmed = idempotencyKey.trim();
  if (!trimmed.startsWith("gf:")) return null;
  const rest = trimmed.slice(3);
  const sep = rest.indexOf(":");
  const table = (sep >= 0 ? rest.slice(0, sep) : rest).trim();
  return table.length > 0 ? table : null;
}

export function formatJobOrigin(
  job: Pick<JobRecord, "write_origin" | "idempotency_key">,
): JobOriginBadge {
  const origin: WriteOrigin | undefined = job.write_origin;
  const modelHint = parseGooseFlowModelHint(job.idempotency_key);
  if (origin && typeof origin === "object" && "managed" in origin) {
    const owner = origin.managed.trim() || "managed";
    return {
      kind: "managed",
      label: owner,
      tone: owner.toLowerCase() === "gooseflow" ? "accent" : "info",
      modelHint,
    };
  }
  if (origin === "override") {
    return {
      kind: "override",
      label: "override",
      tone: "warn",
      modelHint,
    };
  }
  return {
    kind: "adhoc",
    label: "adhoc",
    tone: "",
    modelHint,
  };
}

export function jobHistory<
  T extends Pick<JobRecord, "job_id" | "state" | "sql" | "write_origin" | "idempotency_key">,
>(
  jobs: T[],
  status: string,
  search: string,
  selectedId: string | null,
) {
  const q = search.trim().toLowerCase();
  const filtered = jobs.filter((job) => {
    if (status !== "ALL" && job.state.toUpperCase() !== status) return false;
    if (!q) return true;
    const origin = formatJobOrigin(job);
    return (
      job.sql.toLowerCase().includes(q) ||
      job.job_id.toLowerCase().includes(q) ||
      origin.label.toLowerCase().includes(q) ||
      (origin.modelHint?.toLowerCase().includes(q) ?? false) ||
      (job.idempotency_key?.toLowerCase().includes(q) ?? false)
    );
  });
  const activeJob = filtered.find((job) => job.job_id === selectedId) ?? filtered[0] ?? null;
  return { filtered, activeJob };
}
