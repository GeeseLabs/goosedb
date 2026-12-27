---
title: "15. 安全、鉴权与多租户隔离"
description: GooseDB 的四层纵深防御——aws-lc-rs 验签、细粒度 Scope 与 WFQ 配额、防 CSWSH/DNS 重绑定 HTTP 守卫及 RemoteUntrusted SSRF 围栏。
source: /architecture/security
---

# 15. 安全、鉴权与多租户隔离

开放 HTTP 接口的 Coordinator 天然面临三类经典威胁：恶意网页跨站劫持本机 `goose ui` 或 Worker WebSocket（CSWSH / DNS 重绑定）、恶意 `Goosefile` 将出站 URL 指向云元数据地址窃取宿主机 IAM（SSRF）、以及吵闹租户打满集群线程。GooseDB 在 `goose_io::auth`/`policy.rs` 与 `goose-control` 构建了四层纵深防线：

1. **认证层（`goose_io::auth`）**：基于 `aws-lc-rs`（`aws_lc_rs::constant_time`）支持 SHA-256 哈希静态 Token（`[[auth.tokens]]`）、`HS256` JWT 以及 `RS256`/`ES256` JWKS 验签（JWKS 缓存 300 s，未知 kid 刷新限频每 5 s 最多一次防刷新风暴，且 JWKS URL 受 SSRF 校验）。Worker 使用独立的 `--cluster-token-file` 集群凭据。
2. **授权与多租户公平层**：六个活跃独立 Scope（`query:read`、`query:maintain`、`query:write`、`workspace:override`、`metrics:read`、`cluster:admin`）与表策略 `CatalogPolicyAuthorizer`（`[auth]` / `[auth.catalogs.<name>]`）管数据访问；`PrincipalQuota`（超限返 `429`）与 `tenant` 标签通过 `WfqClock` / `WeightedIoLimiter` 管资源公平——两者严格正交，租户标签绝不授予跨租户数据权限。
3. **浏览器与传输守卫（`goose-control`）**：回环监听强制校验 `Host` 防 DNS 重绑定；**所有 `/api/v1/internal/worker/*`（含 WebSocket `/channel`）一律拒绝携带 `Origin` 头的请求**彻底堵死 CSWSH；`goose ui` 完全禁用远端 Worker 路由；所有响应附带 `X-Content-Type-Options: nosniff` 与 `X-Frame-Options: DENY`，非法 `Content-Type` 返 `415`；服务端 `Goosefile.toml` 仅通过声明式文件/对象存储配合 `POST /api/v1/cluster/reload`、`SIGHUP` 或 `--watch` 热加载，不经 HTTP 回显或覆写。
4. **不可信工作区围栏（`RemoteUntrusted`）**：彻底封禁宿主机环境变量与本地文件访问、关闭 OpenDAL 隐式 IMDS，并由 `HttpUrlPolicy` 拦截所有出站内网与元数据 IP。

## 代码入口与导航

- `crates/goose-io/src/auth.rs`、`policy.rs`、`http_client.rs`、`credentials.rs`
- `crates/goose-control/src/http_server.rs`、`http_protocol.rs`、`worker_channel.rs`
- **上一章：** [← 14. 嵌入与 C11 ABI](./embedding.md) · **下一章：** [16. 可观测性与剖析流水线 →](./observability.md)
