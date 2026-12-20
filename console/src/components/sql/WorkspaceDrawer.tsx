import type { WorkspacePlan } from "../../types";
import { WorkspaceEditor } from "../WorkspaceEditor";
import { WORKSPACE_TEMPLATES } from "./types";

interface WorkspaceDrawerProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  canOverrideWorkspace: boolean;
  workspace: string;
  onWorkspaceChange: (next: string) => void;
  wsStatus: { text: string; tone: "ok" | "err" | "" };
  wsPlan: WorkspacePlan | null;
  wsFormatted: string | null;
  wsPlanOpen: boolean;
  onInspectWorkspace: (showPlan: boolean) => void;
  onFormatApply: () => void;
  onClearWorkspace: () => void;
  onHidePlan: () => void;
}

export function WorkspaceDrawer({
  open,
  onOpenChange,
  canOverrideWorkspace,
  workspace,
  onWorkspaceChange,
  wsStatus,
  wsPlan,
  wsFormatted,
  wsPlanOpen,
  onInspectWorkspace,
  onFormatApply,
  onClearWorkspace,
  onHidePlan,
}: WorkspaceDrawerProps) {
  return (
    <details
      id="workspace-drawer"
      open={open}
      onToggle={(e) => onOpenChange((e.currentTarget as HTMLDetailsElement).open)}
      className={open ? "shrink-0" : "hidden"}
      style={{ background: "var(--bg)", borderBottom: "1px solid var(--border-soft)" }}
    >
      <summary className="hidden">Workspace</summary>
      {canOverrideWorkspace ? (
        <div className="flex flex-col gap-2 px-3.5 py-2.5">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="text-[11.5px] font-semibold" style={{ color: "var(--ink-2)" }}>
                Goosefile Workspace
              </span>
              {WORKSPACE_TEMPLATES.map((tpl) => (
                <button
                  key={tpl.label}
                  className="pill cursor-pointer hover:opacity-80"
                  onClick={() => {
                    const prefix = workspace.trim() ? `${workspace.trimEnd()}\n` : "";
                    onWorkspaceChange(`${prefix}${tpl.dsl}`);
                  }}
                >
                  {tpl.label}
                </button>
              ))}
            </div>
            <div className="flex items-center gap-1.5">
              <span className={`pill ${wsStatus.tone}`}>{wsStatus.text}</span>
              <button
                id="btn-workspace-check"
                className="soft-btn soft-btn-outlined !h-6 !text-[11px]"
                onClick={() => onInspectWorkspace(false)}
              >
                Check
              </button>
              <button
                id="btn-workspace-plan"
                className="soft-btn soft-btn-outlined !h-6 !text-[11px]"
                onClick={() => onInspectWorkspace(true)}
              >
                Plan
              </button>
              {wsFormatted && wsFormatted.trim() !== workspace.trim() && (
                <button
                  className="soft-btn soft-btn-outlined !h-6 !text-[11px]"
                  onClick={onFormatApply}
                >
                  Format
                </button>
              )}
              <button className="soft-btn !h-6 !text-[11px]" onClick={onClearWorkspace}>
                Clear
              </button>
            </div>
          </div>
          {open && (
            <WorkspaceEditor
              id="workspace-input"
              value={workspace}
              onChange={onWorkspaceChange}
              onCheck={() => onInspectWorkspace(false)}
              placeholderText={'[catalogs.lake]\ntype = "iceberg"\nuri = "s3://bucket/warehouse"'}
            />
          )}
          {wsPlanOpen && wsPlan && (
            <div id="workspace-plan-view" className="workspace-plan-box">
              <div className="workspace-plan-head">
                <span>
                  Default catalog: <code>{wsPlan.catalog ?? "(session default)"}</code>
                </span>
                <button className="soft-btn !h-5 !px-1.5 !text-[11px]" onClick={onHidePlan}>
                  Hide plan
                </button>
              </div>
              {wsPlan.mounts.length === 0 && wsPlan.secrets.length === 0 ? (
                <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                  No mounts or credentials declared.
                </div>
              ) : (
                <div className="workspace-plan-list">
                  {wsPlan.mounts.map((m) => (
                    <div key={m.name} className="workspace-plan-row">
                      <span className="pill info !py-0">mount</span>
                      <code className="font-semibold">{m.name}</code>
                      <span className="pill !py-0">{m.kind}</span>
                      <code className="truncate text-[11px]" style={{ color: "var(--ink-2)" }}>
                        {m.uri}
                      </code>
                      <span className="ml-auto text-[11px]" style={{ color: "var(--ink-3)" }}>
                        auth={m.auth} · {m.tables ? m.tables.join(", ") : "runtime discovery"}
                      </span>
                    </div>
                  ))}
                  {wsPlan.secrets.map((sec) => (
                    <div key={sec.name} className="workspace-plan-row">
                      <span className="pill warn !py-0">secret</span>
                      <code className="font-semibold">{sec.name}</code>
                      <span className="pill !py-0">{sec.kind}</span>
                      <span className="text-[11px]" style={{ color: "var(--ink-2)" }}>
                        scope={sec.scope ?? "(unscoped)"}
                      </span>
                      <span className="ml-auto text-[11px]" style={{ color: "var(--ink-3)" }}>
                        sources={sec.sources.join(" → ") || "default"}
                      </span>
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}
        </div>
      ) : (
        <div className="px-3.5 py-2.5 text-[12px]" role="status">
          Workspace overrides are disabled in read-only mode.
        </div>
      )}
    </details>
  );
}
