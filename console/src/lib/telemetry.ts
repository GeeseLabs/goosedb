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

import type { JobRecord, SandboxPosture } from "../types";

export interface ExecutionTelemetrySummary {
  wallMs: number;
  rowsOut: number;
  rowsScanned: number;
  bytesScanned: number;
  memoryLimitBytes: number | null;
  spilledBytes: number;
  resultSpilled: boolean;
  isSpilled: boolean;
  routingLabel: string;
  activeWorkers: number;
}

export function summarizeExecutionTelemetry(
  job: JobRecord | null | undefined,
  sandbox: SandboxPosture | null | undefined,
): ExecutionTelemetrySummary | null {
  if (!job) return null;
  const prog = job.progress;
  const spilledBytes = prog?.spilled_bytes ?? 0;
  const resultSpilled = Boolean(job.result?.spilled);
  const activeWorkers = prog?.active_workers ?? job.needed_workers ?? 0;
  const rawRoute = (job.routing_mode ?? "").trim();
  const routingLabel =
    rawRoute.length > 0
      ? rawRoute
      : activeWorkers > 0
        ? "distributed"
        : "local";
  return {
    wallMs: job.wall_ms ?? 0,
    rowsOut: job.total_rows ?? 0,
    rowsScanned: prog?.rows_scanned ?? 0,
    bytesScanned: job.bytes_scanned ?? prog?.bytes_scanned ?? 0,
    memoryLimitBytes: sandbox?.memory_limit_bytes ?? null,
    spilledBytes,
    resultSpilled,
    isSpilled: spilledBytes > 0 || resultSpilled,
    routingLabel,
    activeWorkers,
  };
}
