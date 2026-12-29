---
title: 日常操作手册 · 平台工程师与集群运维
description: GooseDB Flock 集群的 Day-2 日常运维手册——指标巡检、无重启热重载 Goosefile、优雅排空升级、无停机密钥轮换与脱敏故障剖析导出。
source: /guide/roles/operator
---

# 日常操作手册 · 平台工程师与集群运维

GooseDB 集群刻意保持“无聊且确定”的运维模型：Coordinator 与 Worker 共用同一份二进制，Worker 在查询之间完全无状态，CPU 核数与内存包络（`80%` 算子内存 + `15%` Shuffle 收件箱上限）直接从 Linux cgroup 自动推导。

## 1. 日常巡检：集群健康与 Prometheus `/metrics`

每次值班巡检或变更发布前，先确认成员健康与队列背压：

```sh
export GOOSE_CONNECT="http://127.0.0.1:8080"
export GOOSE_ADMIN_TOKEN="$(cat /run/secrets/admin-token)"

# 查看在线 Worker、沙箱姿态与缓存状态
curl -fsS -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  "$GOOSE_CONNECT/api/v1/cluster"

# 检查 Prometheus 关键指标（租户公平、I/O 队列、推测执行与作业数）
curl -fsS -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  "$GOOSE_CONNECT/metrics" | grep -E '^goose_(tenant_|io_|speculative_|jobs_)' | head -n 30
```

告警大盘建议盯紧四个信号：
- **Worker 租约抖动与掉线**：尽早发现网络分区或容器 OOM。
- **`HostIoScheduler` 队列等待（`goose_io_*`）**：对象存储或本地盘排队时间上升往往早于查询超时暴露 S3 限流（`429`/`503`）或 NVMe 饱和。
- **落盘量与 Shuffle 溢出 S3**：本地盘频繁触发 `>= 80%` 溢出到对象存储，说明 Worker 内存偏紧或存在严重数据倾斜。
- **推测备份任务（`goose_speculative_tasks_launched_total`）**：持续触发说明某台宿主机存在硬件噪声或磁盘退化。

## 2. 无重启热重载 Catalog、策略与 Token

新增 Catalog 挂载、调整 `[auth.catalogs]` 策略或更新静态 Token 无需重启 Coordinator。GooseDB 按“请求级代际固定（Generation Pinning）”原子热重载，在途作业继续用旧快照跑完，非法配置直接拒绝且不影响现网：

- **命令行触发（CI/CD 或运维终端）：**

```sh
goose workspace check ./Goosefile.toml
goose workspace reload -C "$GOOSE_CONNECT" --token "$GOOSE_ADMIN_TOKEN"
```

- **自动监听文件变更（`--watch`）：** 启动 `goose serve --watch -w /etc/goose/Goosefile.toml`（`goose flock up` 与 `goose ui -w /etc/goose/Goosefile.toml --watch` 同样支持；与 `serve` 一样，`goose ui --watch` 须显式指定 `-w`、`GOOSE_WORKSPACE` 或 `[server].workspace`）。500 ms 轻量内容哈希/mtime 轮询天然兼容 Kubernetes ConfigMap 原子 symlink 切换；遇到语法错误的 TOML 仅记告警日志并保留旧配置。
- **Web Console 触发重载（`Cluster ⌘3`）：** 运维人员在磁盘或对象存储更新声明式 `Goosefile.toml` 后，可通过 **Reload**（`POST /api/v1/cluster/reload`）或 `--watch` / `SIGHUP` 原子化热加载新配置。

每次重载后注意检查返回的 `restart_required_fields`：启动期不可热更字段（如 `read_only`、`threads`、`drain_timeout`、`idle_exit`、监听地址）会明确提示，绝不静默吞掉。

## 3. 扩缩容与零中断滚动升级

由于 Worker 无状态，扩缩容与节点维护非常直接：

```sh
# 在 Kubernetes 弹性扩缩 Worker（Compose 可用 --scale worker=N）
kubectl scale deployment/goose-worker --replicas=8

# 维护单个 Worker 前先优雅排空（不再接新任务，等在途阶段自然跑完）
curl -fsS -X PATCH -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"state":"draining"}' \
  "$GOOSE_CONNECT/api/v1/workers/$WORKER_ID"
```

升级时保持 Coordinator 与 Worker 处于同一协议版本标签（`PROTOCOL_VERSION` 不一致会在握手期拒绝）。开启 `--state-uri` 的 Coordinator 在 Kubernetes 中请使用 `strategy: type: Recreate`，防止新 Pod 在旧 Pod 排空前抢占 `<state-uri>/lease.json`。

## 4. 无停机轮换集群密钥

1. 在 `--cluster-token-file`（或 TOML `[auth].cluster_token_files`）第二行追加新密钥（第一行保持当前主密钥），执行一次重载（`goose workspace reload` 或 `SIGHUP`），此时监听端同时接受新旧两把密钥。
2. 滚动重启 Worker 切换到新密钥。
3. 将新密钥提至第一行并重载；确认所有节点切换完毕后删除旧密钥再重载一次。

## 5. 故障排障与脱敏剖析包导出

线上排查超时或慢查询且不能泄露业务 SQL 时：

1. 查看 `/api/v1/jobs/{id}` 中的 `error_code`、`routing_mode`、`routing_reason` 与 `needed_workers`。
2. 直接从 Coordinator 导出**脱敏且限体积**的 `goose-profile-v1` 剖析文件：

```sh
curl -fsS -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  "$GOOSE_CONNECT/api/v1/jobs/$JOB_ID/profile?redacted=true&max_bytes=4194304" \
  -o "incident-${JOB_ID}.gprof.jsonl"
```

3. 将文件拖入 **Console → Profile (`⌘4`)** 本地回放（无需连线上集群，界面明确标注 `Local in browser` 与 `Redacted` 徽章），或直接附到研发工单中。

## 相关指南与参考

- [集群运维手册](../cluster/operations-runbook.md)
- [安全与多租户部署](../cluster/security-and-deployment.md)
- [Coordinator 与无状态 Worker](../cluster/coordinator-and-workers.md)
- [内存预算、缓存与落盘](../caching-and-spill.md)
- [Profile 格式规范（`goose-profile-v1`）](../../reference/profile-format.md)
