---
title: Daily Playbook · Platform Engineer & Cluster Operator
description: Day-2 operations playbook for GooseDB Flocks — scaling stateless workers, live Goosefile hot reload, graceful drain and rolling upgrades, zero-downtime key rotation, Prometheus alerting, and redacted incident triage.
---

# Daily Playbook · Platform Engineer & Cluster Operator

GooseDB clusters are intentionally boring to operate: one binary serves both coordinator and worker roles, workers carry zero persistent state between queries, and CPU/memory envelopes derive automatically from Linux cgroups (`80%` operator RAM envelope + `15%` shuffle inbox cap).

## 1. Daily Health Check: Cluster State & Prometheus `/metrics`

Start every shift or deployment check by inspecting live membership and queue backpressure:

```sh
export GOOSE_CONNECT="http://127.0.0.1:8080"
export GOOSE_ADMIN_TOKEN="$(cat /run/secrets/admin-token)"

# Inspect active workers, sandbox posture, and cache health
curl -fsS -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  "$GOOSE_CONNECT/api/v1/cluster"

# Check Prometheus metrics (tenant fairness, I/O queues, speculation, active jobs)
curl -fsS -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  "$GOOSE_CONNECT/metrics" | grep -E '^goose_(tenant_|io_|speculative_|jobs_)' | head -n 30
```

Watch four core SRE indicators in Grafana / Prometheus:
- **Worker lease flaps & unhealthy slots:** catch network partitions or OOM kills early.
- **`HostIoScheduler` queue wait (`goose_io_*`):** rising object-store or local-disk queue wait reveals S3 throttling (`429`/`503`) or saturated scratch NVMe before queries time out.
- **Spill volume & shuffle S3 overflow:** frequent local-disk `>= 80%` overflow to object storage signals under-provisioned worker RAM or a skewed join.
- **Speculative task launches (`goose_speculative_tasks_launched_total`):** persistent straggler backups pinpoint a noisy host or degraded NVMe volume.

## 2. Update Catalogs, Policies & Tokens Without Restarting

Never restart a live coordinator just to add a catalog mount, tighten `[auth.catalogs]` policies, or update static tokens. GooseDB reloads `Goosefile.toml` atomically under a pinned generation so in-flight jobs finish cleanly and invalid configs are rejected without touching live traffic:

- **From CLI (CI/CD or operator workstation):**

```sh
# Validate first, then trigger an atomic hot reload
goose workspace check ./Goosefile.toml
goose workspace reload -C "$GOOSE_CONNECT" --token "$GOOSE_ADMIN_TOKEN"
```

- **Automatic ConfigMap / file watch (`--watch`):** start `goose serve --watch -w /etc/goose/Goosefile.toml` (also supported on `goose flock up` and `goose ui -w /etc/goose/Goosefile.toml --watch`, which likewise requires an explicit `-w`, `GOOSE_WORKSPACE`, or `[server].workspace`). Lightweight 500 ms content-hash/mtime polling automatically handles Kubernetes ConfigMap atomic symlink swaps—invalid TOML logs a warning and keeps the active generation intact.
- **Live reload in Web Console (`Cluster ⌘3`):** After updating the declarative `Goosefile.toml` on disk or remote object storage, `cluster:admin` operators can trigger an atomic reload via **Reload** (`POST /api/v1/cluster/reload`) or let `--watch` / `SIGHUP` apply it automatically.

Always inspect `restart_required_fields` in the reload summary: startup-only fields (`read_only`, `threads`, `drain_timeout`, `idle_exit`, listen addresses) are explicitly reported rather than silently ignored.

## 3. Scale Workers & Perform Zero-Downtime Upgrades

Because workers are stateless, scaling and rolling maintenance take two commands:

```sh
# Scale workers horizontally in Kubernetes (or Docker Compose --scale worker=N)
kubectl scale deployment/goose-worker --replicas=8

# Gracefully drain a specific worker before host maintenance (finishes active stages, accepts no new work)
curl -fsS -X PATCH -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"state":"draining"}' \
  "$GOOSE_CONNECT/api/v1/workers/$WORKER_ID"
```

During upgrades, keep coordinator and workers on the **same protocol release tag** (`PROTOCOL_VERSION` mismatch is rejected at handshake). When `--state-uri` is enabled on the coordinator, use `strategy: type: Recreate` in Kubernetes so the replacement coordinator does not steal `<state-uri>/lease.json` while the old pod is still draining live jobs.

## 4. Rotate Cluster Keys With Zero Downtime

1. Add the new key to `--cluster-token-file` (or `[auth].cluster_token_files`) as the **second** line while keeping the current primary key on line 1, then reload (`goose workspace reload` or `SIGHUP`). Listeners now accept both keys.
2. Roll workers onto the new key.
3. Promote the new key to line 1, reload, and once all workers use it, remove the retired key and reload once more.

## 5. Incident Triage & Redacted Bug Reports

When investigating a production timeout or bad query without exposing customer SQL:

1. Check `/api/v1/jobs/{id}` for `error_code`, `routing_mode`, `routing_reason`, and `needed_workers`.
2. Export a **redacted, size-bounded** `goose-profile-v1` archive directly from the coordinator:

```sh
curl -fsS -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  "$GOOSE_CONNECT/api/v1/jobs/$JOB_ID/profile?redacted=true&max_bytes=4194304" \
  -o "incident-${JOB_ID}.gprof.jsonl"
```

3. Inspect locally in **Console → Profile (`⌘4`)** (no live cluster connection needed; the player displays `Local in browser` and `Redacted` badges) or attach the redacted `.gprof.jsonl` safely to an engineering issue.

## Related Guides & Reference

- [Operations Runbook](../cluster/operations-runbook.md)
- [Security & Multi-Tenant Deployment](../cluster/security-and-deployment.md)
- [Coordinator & Workers](../cluster/coordinator-and-workers.md)
- [Memory Budgets, Cache & Spill](../caching-and-spill.md)
- [CLI Reference](../../reference/cli.md) · [Profile Format Reference](../../reference/profile-format.md)
