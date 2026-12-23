import { AlertTriangle, CheckCircle2, FileCode2, RefreshCw, RotateCcw, Save } from "lucide-react";
import { useCallback, useEffect, useState } from "react";
import { ApiError, api } from "../../api";
import { fmtNum } from "../../lib/format";
import type { PutWorkspaceResponse, WorkspaceDocumentResponse } from "../../types";
import { WorkspaceEditor } from "../WorkspaceEditor";

interface WorkspaceConfigCardProps {
  authEpoch: number;
  canReload: boolean;
  externalRestartFields?: string[];
  externalWarnings?: string[];
  onReloadCluster: () => Promise<void>;
  onClusterChanged: () => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

export function WorkspaceConfigCard({
  authEpoch,
  canReload,
  externalRestartFields = [],
  externalWarnings = [],
  onReloadCluster,
  onClusterChanged,
  onToast,
}: WorkspaceConfigCardProps) {
  const [doc, setDoc] = useState<WorkspaceDocumentResponse | null>(null);
  const [draft, setDraft] = useState("");
  const [loading, setLoading] = useState(false);
  const [validating, setValidating] = useState(false);
  const [saving, setSaving] = useState(false);
  const [reloadingDisk, setReloadingDisk] = useState(false);
  const [preview, setPreview] = useState<PutWorkspaceResponse | null>(null);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [conflictMsg, setConflictMsg] = useState<string | null>(null);
  const [restartFields, setRestartFields] = useState<string[]>([]);
  const [warnings, setWarnings] = useState<string[]>([]);

  const loadWorkspace = useCallback(async () => {
    setLoading(true);
    setErrorMsg(null);
    setConflictMsg(null);
    try {
      const next = await api.getWorkspace();
      setDoc(next);
      setDraft(next.content);
      setPreview(null);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Failed to load server workspace");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadWorkspace();
  }, [authEpoch, loadWorkspace]);

  const dirty = doc !== null && draft !== doc.content;
  const editable = Boolean(doc?.editable);
  const mergedRestartFields = Array.from(new Set([...externalRestartFields, ...restartFields]));
  const mergedWarnings = Array.from(new Set([...externalWarnings, ...warnings]));

  async function handleValidatePreview() {
    if (!doc || !editable || validating || saving) return;
    setValidating(true);
    setErrorMsg(null);
    setConflictMsg(null);
    try {
      const res = await api.putWorkspace(draft, doc.etag, { dryRun: true });
      setPreview(res);
      setRestartFields(res.restart_required_fields ?? []);
      setWarnings(res.warnings ?? []);
      onToast(
        res.changes.length > 0
          ? `Validation passed (${fmtNum(res.changes.length)} changes)`
          : "Validation passed (no effective changes)",
        res.restart_required_fields?.length ? "warn" : "ok",
      );
    } catch (err) {
      setPreview(null);
      if (err instanceof ApiError && err.status === 409) {
        setConflictMsg(err.message);
      } else {
        setErrorMsg(err instanceof Error ? err.message : "Workspace validation failed");
      }
    } finally {
      setValidating(false);
    }
  }

  async function handleSaveAndReload() {
    if (!doc || !editable || saving || validating) return;
    setSaving(true);
    setErrorMsg(null);
    setConflictMsg(null);
    try {
      const res = await api.putWorkspace(draft, doc.etag, { dryRun: false });
      setDoc((prev) => (prev ? { ...prev, content: draft, etag: res.etag } : prev));
      setPreview(res);
      setRestartFields(res.restart_required_fields ?? []);
      setWarnings(res.warnings ?? []);
      onClusterChanged();
      onToast(
        res.restart_required_fields?.length
          ? `Saved & reloaded (${fmtNum(res.mounts)} mounts); restart required for startup-only fields`
          : `Saved & reloaded workspace (${fmtNum(res.mounts)} mounts)`,
        res.restart_required_fields?.length ? "warn" : "ok",
      );
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        setConflictMsg(err.message);
      } else {
        setErrorMsg(err instanceof Error ? err.message : "Failed to save workspace");
      }
    } finally {
      setSaving(false);
    }
  }

  async function handleReloadFromDisk() {
    if (!canReload || reloadingDisk) return;
    setReloadingDisk(true);
    setErrorMsg(null);
    setConflictMsg(null);
    try {
      await onReloadCluster();
      await loadWorkspace();
    } finally {
      setReloadingDisk(false);
    }
  }

  const busy = loading || validating || saving || reloadingDisk;

  return (
    <div id="server-workspace-card" className="nb-card">
      <div className="nb-card-head flex-wrap gap-2">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          <FileCode2 size={14} style={{ color: "var(--ink-2)" }} />
          <h3>Server workspace</h3>
          <span className="pill mono">{doc?.path_basename ?? "No file attached"}</span>
          {doc?.read_only ? (
            <span className="pill warn">Read-Only</span>
          ) : doc?.editable ? (
            <span className="pill ok">Editable</span>
          ) : (
            <span className="pill">Not Editable</span>
          )}
          {doc?.has_redacted_secrets && (
            <span className="pill warn" title="Inline credentials are masked and cannot be overwritten over HTTP">
              Redacted Secrets
            </span>
          )}
          {dirty && <span className="pill info">Unsaved</span>}
        </div>
        <div className="flex flex-wrap items-center gap-1.5">
          <button
            id="btn-workspace-reload-disk"
            className="nb-btn nb-btn-sm"
            disabled={!canReload || busy}
            title="Reload configuration and workspace mounts from disk (POST /api/v1/cluster/reload)"
            onClick={() => void handleReloadFromDisk()}
          >
            <RefreshCw size={12} className={reloadingDisk ? "animate-spin" : ""} />
            Reload from Disk
          </button>
          {editable && (
            <>
              <button
                id="btn-workspace-preview"
                className="nb-btn nb-btn-sm"
                disabled={busy}
                onClick={() => void handleValidatePreview()}
              >
                <CheckCircle2 size={12} />
                {validating ? "Validating..." : "Validate / Preview"}
              </button>
              <button
                id="btn-workspace-save"
                className="nb-btn nb-btn-sm nb-btn-run"
                disabled={busy || !dirty}
                onClick={() => void handleSaveAndReload()}
              >
                <Save size={12} />
                {saving ? "Saving..." : "Save & Reload"}
              </button>
              {dirty && (
                <button
                  className="nb-btn nb-btn-sm"
                  disabled={busy}
                  onClick={() => {
                    if (doc) setDraft(doc.content);
                    setPreview(null);
                    setErrorMsg(null);
                    setConflictMsg(null);
                  }}
                >
                  <RotateCcw size={12} />
                  Reset
                </button>
              )}
            </>
          )}
        </div>
      </div>

      <div className="flex flex-col gap-3 p-4">
        {mergedRestartFields.length > 0 && (
          <div
            id="workspace-restart-banner"
            role="status"
            className="flex items-start gap-2 rounded px-3 py-2 text-[12px]"
            style={{
              background: "var(--surface-subtle)",
              border: "1px solid var(--warn)",
              color: "var(--ink)",
            }}
          >
            <AlertTriangle size={14} className="mt-0.5 shrink-0" style={{ color: "var(--warn)" }} />
            <div className="min-w-0">
              <strong>Restart required</strong> for startup-only fields:{" "}
              <code className="mono">{mergedRestartFields.join(", ")}</code>
            </div>
          </div>
        )}

        {mergedWarnings.length > 0 && (
          <div
            id="workspace-warnings-banner"
            role="status"
            className="flex flex-col gap-1 rounded px-3 py-2 text-[12px]"
            style={{
              background: "var(--surface-subtle)",
              border: "1px solid var(--border)",
              color: "var(--ink-2)",
            }}
          >
            {mergedWarnings.map((warning) => (
              <div key={warning}>{warning}</div>
            ))}
          </div>
        )}

        {conflictMsg && (
          <div
            id="workspace-conflict-banner"
            role="alert"
            className="flex flex-wrap items-center justify-between gap-2 rounded px-3 py-2 text-[12px]"
            style={{
              background: "var(--surface-subtle)",
              border: "1px solid var(--warn)",
              color: "var(--ink)",
            }}
          >
            <div className="flex items-center gap-2">
              <AlertTriangle size={14} style={{ color: "var(--warn)" }} />
              <span>
                <strong>409 Conflict:</strong> {conflictMsg}
              </span>
            </div>
            <button
              id="btn-workspace-load-latest"
              className="nb-btn nb-btn-sm"
              disabled={loading}
              onClick={() => void loadWorkspace()}
            >
              <RefreshCw size={12} className={loading ? "animate-spin" : ""} />
              Load latest from disk
            </button>
          </div>
        )}

        {errorMsg && (
          <div
            id="workspace-error-banner"
            role="alert"
            className="rounded px-3 py-2 text-[12px]"
            style={{
              background: "var(--surface-subtle)",
              border: "1px solid var(--err)",
              color: "var(--err-text, var(--err))",
            }}
          >
            {errorMsg}
          </div>
        )}

        {doc?.has_redacted_secrets ? (
          <p className="ops-note m-0">
            Inline credentials in this workspace are masked as <code>&lt;redacted&gt;</code>. Edit inline secrets
            directly on disk or migrate them to <code>env</code> / <code>file</code> references before saving over HTTP.
          </p>
        ) : doc?.has_auth_section && doc.editable ? (
          <p className="ops-note m-0">
            <code>[auth]</code> sections cannot be added, modified, or removed online; edit catalogs, tables, views,
            or limits here, or update <code>[auth]</code> on disk and click Reload from Disk.
          </p>
        ) : null}

        {doc && !doc.editable && (
          <p className="ops-note m-0">
            {doc.read_only
              ? "Server is running in read-only mode. Online edits are disabled; Reload from Disk remains available to cluster:admin."
              : "No writable local Goosefile is attached to this server."}
          </p>
        )}

        {doc && (doc.editable || doc.content.length > 0) && (
          <div
            className="overflow-hidden rounded"
            style={{ border: "1px solid var(--border-soft)" }}
          >
            <WorkspaceEditor
              id="server-workspace-editor"
              value={draft}
              onChange={(next) => {
                setDraft(next);
                setPreview(null);
              }}
              onCheck={editable ? () => void handleValidatePreview() : undefined}
              height="240px"
              readOnly={!editable}
            />
          </div>
        )}

        {preview && (
          <div
            id="workspace-preview-summary"
            className="flex flex-col gap-1.5 rounded px-3 py-2 text-[12px]"
            style={{
              background: "var(--surface-subtle)",
              border: "1px solid var(--border-soft)",
            }}
          >
            <div className="flex flex-wrap items-center gap-2">
              <span className="pill ok">{preview.dry_run ? "Dry-run valid" : "Saved & reloaded"}</span>
              <span className="mono text-[11px]" style={{ color: "var(--ink-3)" }}>
                mounts={fmtNum(preview.mounts)} · etag={preview.etag.slice(0, 12)}
              </span>
            </div>
            {preview.changes.length === 0 ? (
              <div className="ops-note">No effective catalog, table, view, or limit changes detected.</div>
            ) : (
              <pre className="plan-pre !m-0 !text-[11.5px]">{preview.diff.trim()}</pre>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
