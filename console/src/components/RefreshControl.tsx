import { RefreshCw } from "lucide-react";
import type { CoordinatorStatus } from "../api";
import { statePillTone } from "../lib/format";

export interface RefreshControlProps {
  coordinatorStatus: CoordinatorStatus;
  updatedLabel: string;
  lastUpdatedMs: number | null;
  pollIntervalMs: number;
  refreshing: boolean;
  onPollIntervalChange: (nextMs: number) => void;
  onRefresh: () => void;
}

export function RefreshControl({
  coordinatorStatus,
  updatedLabel,
  lastUpdatedMs,
  pollIntervalMs,
  refreshing,
  onPollIntervalChange,
  onRefresh,
}: RefreshControlProps) {
  return (
    <div
      className="flex shrink-0 items-center gap-1.5 rounded px-2 py-1"
      style={{
        background: "var(--surface-subtle)",
        border: "1px solid var(--border-soft)",
      }}
      title="Controls cluster & list auto-refresh without interrupting your SQL editor."
    >
      <span
        className="inline-block h-2 w-2 shrink-0 rounded-full"
        title={coordinatorStatus}
        style={{ background: `var(--${statePillTone(coordinatorStatus) || "ink-muted"})` }}
      />
      <span
        className="mono hidden text-[11px] sm:inline"
        style={{ color: "var(--ink-3)" }}
        title={lastUpdatedMs ? `Last synced at ${new Date(lastUpdatedMs).toLocaleTimeString()}` : undefined}
      >
        {updatedLabel}
      </span>
      <select
        aria-label="Auto-refresh interval"
        className="nb-select !h-[22px] !border-none !bg-transparent !px-1 !text-[11px]"
        value={pollIntervalMs}
        onChange={(e) => onPollIntervalChange(Number(e.target.value))}
      >
        <option value={0}>Auto: Off</option>
        <option value={2000}>Every 2s</option>
        <option value={5000}>Every 5s</option>
        <option value={15000}>Every 15s</option>
        <option value={30000}>Every 30s</option>
      </select>
      <button
        className="nb-btn nb-btn-sm nb-btn-ink !h-[23px] !px-2"
        onClick={onRefresh}
        disabled={refreshing}
        title="Refresh now"
      >
        <RefreshCw size={11} className={refreshing ? "animate-spin" : ""} />
        Refresh
      </button>
    </div>
  );
}
