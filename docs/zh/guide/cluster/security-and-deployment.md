---
title: 安全与多租户部署
description: GooseDB 的默认失败闭合鉴权、精细权限作用域、多租户 WFQ 隔离、SSRF 防护与 Kubernetes 部署要点。
source: /guide/cluster/security-and-deployment
---

# 安全与多租户部署

GooseDB 在多租户集群中默认执行失败闭合（fail-closed）的 Bearer 鉴权、租户配额隔离、本地路径围栏与出站 SSRF 防护。Coordinator 不维护用户数据库，所有权限与资源配额均由经过签名的令牌或服务端静态配置无状态解析。

## 运行时隔离与出站 SSRF 防护

GooseDB 将运维侧挂载的受信任基线与客户端按请求提交的不可信工作区严格分离：

- **双作用域运行时**：`goose serve` 启动时根据 `<WAREHOUSE>` 与 `-w` / `--workspace <Goosefile>` 构建宿主基线（支持 Unix `SIGHUP` 原子热重载）。每次 `POST /api/v1/jobs` 请求都会将该基线克隆为短暂的单作业会话，作业结束即销毁，不在磁盘落盘密钥或作业元数据，也不跨作业共享 `TEMP TABLE`。
- **本地路径围栏**：启动基线中的本地 Catalog 目录与表路径定义了允许访问的本地根目录。越界路径、悬空软链接、写入软链接以及包含 `..` 的通配符均返回 HTTP `403`；传入 `--allow-local-paths` 仅放宽受信任基线外的本地路径限制，绝不放宽 SSRF 或凭据校验。
- **环境凭据隔离**：对象存储默认禁用宿主环境变量与云厂商实例元数据（IMDS）隐式探测；仅受信任宿主 `Goosefile` 显式声明时才启用专用 IMDSv2 通道（禁用代理与重定向）。远程作业请求中的 `workspace` JSON 拒绝宿主表达式（如 `env(...)`、`file(...)`、`aws_chain(...)`）、本地文件字段与本地目录挂载，仅允许字面量临时凭据、`auth.passthrough` 与 `auth.oidc_sts`。
- **出站 HTTP 与 SSRF 拦截**：所有外部网络请求禁用系统代理并在每次自定义 DNS 解析与重定向（最多 10 次）时校验目标 IP：
  - **OIDC JWKS 拉取**（仅限 `https://` 或回环 `http://`，禁止 URL 用户信息与重定向）：拦截链路本地地址（`169.254.0.0/16`、`fe80::/10`）、AWS IPv6 IMDS（`fd00:ec2::254`）、阿里云元数据地址（`100.100.100.200`）与 `metadata.google.internal`。
  - **远程作业工作区**：在上述规则基础上，进一步拦截回环地址（`localhost`、`127.0.0.0/8`、`::1`）、未指定地址（`0.0.0.0`、`::`）、RFC 1918 私网网段（`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`）、CGNAT（`100.64.0.0/10`）、基准测试网段（`198.18.0.0/15`）、IPv6 ULA（`fc00::/7`）、文档/组播/广播地址以及 IPv4 映射的 IPv6 地址。

## 无状态认证（Bearer AuthN）

每个通过校验的客户端 Bearer 令牌都会解析为五元组 `(subject, tenant, roles, scopes, quota)`，而节点间 RPC 则使用独立的集群密钥。

### 内部集群令牌（`--cluster-token-file`）

- 内部 Worker HTTP 接口（`/api/v1/internal/worker/*`）、Worker 直连 TCP RPC 与分布式 `OPTIMIZE` 使用 `--cluster-token-file <PATH>`、环境变量 `GOOSE_CLUSTER_TOKEN_FILE`、`[auth].cluster_token_file` 或 `[auth].cluster_token_files` 指定的集群密钥。
- 客户端令牌访问 Worker 内部接口会被拒绝，集群令牌访问 `/api/v1/*` 或 `/metrics` 则返回 `401`；若启用了客户端认证但未显式配置集群令牌，Coordinator 会自动生成不落日志的进程内随机密钥。
- 令牌文件大小上限为 `32 KiB`（自动去除末尾 `\r` / `\n`，仅允许可打印 ASCII `0x21..=0x7E`），服务端通过常量时间 SHA-256 比对且绝不在错误信息中回显密钥。

### 集群密钥轮换与热重载

`--cluster-token-file` 每行一个密钥，忽略空行与以 `#` 开头的注释。也可在 TOML 的 `[auth]` 中按顺序设置 `cluster_token_files = ["current.key", "next.key"]`，相对路径从配置文件所在目录解析。发起连接时使用第一个密钥，接收新连接时校验全部密钥。

1. 在所有节点上将新密钥追加到旧密钥之后，逐一重载协调器并滚动重启 Worker。
2. 确认所有接收端均接受两个密钥后，将新密钥移到首位，再次重载协调器并滚动重启 Worker。
3. 确认所有发送端均使用新密钥且旧作业已结束后，移除旧密钥并重复上述重载和重启操作。

管理员向 `POST /api/v1/cluster/reload` 发送空请求体或 JSON `{}`。Unix 上也可向协调器发送 `SIGHUP`。服务端会一起校验并替换 Goosefile、静态令牌（含 TOML 令牌和 `--token-file`）与集群密钥。失败时保留原配置，运行中的作业继续使用原工作区快照。关闭客户端或集群身份验证需要重启。监听地址和存储层级等启动参数需重启后生效。

### 监听策略与客户端认证模式

回环地址 `--http`（`127.0.0.1`、`::1`、`localhost`）默认允许免认证本地调试（仍启用 `Host`、`Origin` 与 `415` 校验）；绑定非回环地址时，必须显式配置以下三种互斥模式之一，否则拒绝启动：

1. **生产客户端认证**（通过 CLI 参数、环境变量或 `--config` TOML 的 `[auth]` 段配置）：
   - **单静态令牌**：`--token` 或 `--token-file`（`GOOSE_TOKEN`、`GOOSE_TOKEN_FILE`、`[auth].token_file`），授予全部八个运维权限作用域。
   - **多租户作用域令牌（`[[auth.tokens]]`）**：声明 `subject`、可选 `tenant`（省略时默认为 `"default"`）、明文 `token` 或 64 位十六进制 `sha256` 摘要（禁止空值或重复摘要），可选 `roles`、`scopes`（空数组 `scopes = []` 表示零权限；省略 `scopes` 时按 `roles` 映射，两者均省略时授予全部作用域）及 `quota`。
   - **HMAC（`HS256`）或 OIDC + JWKS（`RS256`、`ES256`）**：配置 `[auth].hmac_secret*`（至少 `32` 字节）加签发方/受众（`GOOSE_HMAC_*`），或配置 `oidc_jwks_uri`、`oidc_issuer`、`oidc_audience`（`GOOSE_OIDC_*`，拒绝 `alg: none` / `crit` / `b64`，公钥缓存 `300 s` TTL、`5 s` 刷新冷却、上限 `256 KiB` / `128` 把密钥）。校验项涵盖 `iss`、`aud`、`exp`/`nbf`（允许 `60 s` 时钟偏移）、`sub`、`tenant_claim`（`GOOSE_TENANT_CLAIM`，默认 `"tenant"`，自定义声明缺失时直接拒绝）、`roles`/`scope`/`scp` 与配额声明。
2. **临时开发令牌（`--dev-token`）**：启动时向 `stderr` 打印一次性 256 位随机 Bearer 令牌。
3. **显式免认证（`--insecure-no-auth`）**：或设置 `GOOSE_INSECURE_NO_AUTH=true`，允许非回环免认证访问并在日志输出 `WARN` 告警横幅。

```toml
[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"

[[auth.tokens]] # 方式 A：带作用域与配额的静态令牌（与 hmac_* 及 oidc_* 互斥）
sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
subject = "svc:analytics-reader"
tenant = "acme"
scopes = ["query:read"]
quota = { max_memory = "1GiB", max_timeout = "30s", max_scan = "5GiB", max_concurrency = 4 }

# 方式 B：OIDC JWKS 验签
# oidc_jwks_uri = "https://idp.example.com/.well-known/jwks.json"
# oidc_issuer = "https://idp.example.com/"
# oidc_audience = "goose-prod"
# tenant_claim = "org_id"
```

## 出站 Catalog 与对象存储身份委派

使用 JWT 认证的调用方可将已验签身份向下游存储委派（静态令牌、`--dev-token`、集群令牌与匿名会话不可委派）。在 Iceberg REST 挂载上配置 `auth.passthrough` 可直接透传 JWT 或执行 RFC 8693 令牌交换（`token_exchange_uri`），将表级临时凭据下发给 Worker；在 S3 挂载或使用 AWS 签名的 Iceberg REST 挂载上配置 `auth.oidc_sts` 可按调用方身份换取 STS 临时凭据。所有交换凭据仅在内存中按调用方令牌与最早过期时间隔离缓存，并强制执行 SSRF 校验（详见 [Goosefile 参考手册](../../reference/workspace-dsl.md)）。

## 精细权限作用域、多租户 WFQ 与传输层防护

八个受支持的权限作用域（含六个活跃 HTTP 作用域与两个预留 Notebook 作用域）彼此独立（拥有 `cluster:admin` 不会自动获得 `query:read` 或 `query:write`），缺少所需作用域的请求均返回 HTTP `403`：

| 权限作用域 | 允许执行的操作 |
| --- | --- |
| `query:read` | 只读 SQL（`SELECT`、`WITH`、`VALUES`、`SHOW`、`DESCRIBE`、`SUMMARIZE`、`EXPLAIN`、`CALL sample_query`、`system.*` 与 `information_schema.*` 元数据视图及 `iceberg_*` 元数据函数）以及查询/取消调用方自己的作业 |
| `query:maintain` | 执行语句级 `OPTIMIZE` 压缩与表维护（配合 `managed-writer:<owner>` 角色可用于 `goose.managed_by` 受管表），不授予通用 DML/DDL 写权限 |
| `query:write` | 创建和删除上传文件，以及引擎支持的写与维护 SQL（`CREATE`、`CLONE`、`ALTER`、`DROP`、`INSERT`、`UPDATE`、`DELETE`、`MERGE`、`COPY`、`REGISTER`、`OPTIMIZE`、`CALL` 样本装载） |
| `workspace:override` | 提交作业或 `dry_run` 查询时提供非空的 `workspace` 叠加层 |
| `notebook:read` | 预留 Notebook 只读作用域（静态/JWT 配置接受该标签，`1.0` 暂无独立 HTTP 端点） |
| `notebook:write` | 预留 Notebook 写入作用域（静态/JWT 配置接受该标签，`1.0` 暂无独立 HTTP 端点） |
| `metrics:read` | 仅抓取 Prometheus `GET /metrics`（面向监控采集的最小权限作用域） |
| `cluster:admin` | `/metrics`、`/api/v1/cluster`、`/api/v1/workers/{id}`（查看槽位或排空/恢复）、`POST /api/v1/cluster/reload`、跨调用方查看和取消作业、`override` 写入以及 `X-Goose-Tenant` 请求头 |

写入语句读取源表时还需 `query:read`。`--read-only` 模式禁止 SQL 写入、创建和删除上传文件以及非空工作区覆盖。如需在不执行 SQL 的前提下校验语法、计划与权限，请向 `POST /api/v1/query` 传入 `dry_run: true`。

- **多租户标签与作业归属**：非管理员仅能访问自己的作业（访问他人作业返回 `404`），`idempotency_key` 按调用方与工作区摘要严格隔离。每个租户标签（`tenant_id`）用于公平调度分组与指标归因；启用认证时，仅拥有 `cluster:admin` 的网关可传入 `X-Goose-Tenant` 请求头覆写租户标识（否则返回 `403`）。
- **租户资源配额**：单次作业的 `limits`（`memory_limit`、`timeout_ms`、`max_scan_bytes`）取 `min(服务端上限, 调用方配额, 请求参数)`；超出 `max_concurrency` 时返回 HTTP `429`（附 `Retry-After: 1`）。
- **HTTP、Worker TCP 与 TLS 边界**：服务端拒绝缺失或重复的 `Host`、`Origin`、`Authorization`、`Content-Type`、`Content-Length` 与 `X-Goose-Tenant` 头（`400`），拦截非法 `Origin` / `Origin: null` 与跨站回环请求（`403`），强制 JSON 请求体声明 `Content-Type: application/json`（`415`），限制 Worker 认证前握手帧不超过 `64 KiB`（最大 `256` 并发连接），并要求 `--cors-allow-origin` 指定精确来源（拒绝通配符 `*`）。生产环境建议在 Ingress 或反向代理层终止 HTTPS。

## 服务端目录访问策略与作业归属

目录可见性与角色权限直接内联配置在服务端配置（`server.toml` 的 `[auth]` 与 `[auth.catalogs.<name>]`）中，不再写在 `Goosefile.toml` 中。

```toml
# server.toml
[auth]
default_deny = true            # 配置 [auth.catalogs] 后的默认值

[auth.catalogs.finance]
allow_roles = ["analyst", "auditor"]
maintain_roles = ["compactor"]
write_roles = ["accountant", "manager"]

[auth.catalogs.marketing]
allow_roles = ["marketer", "analyst"]
write_roles = ["marketing-etl"]

[auth.catalogs.sample]
public = true
```

修改 `[auth.catalogs.*]` 后可通过 `POST /api/v1/cluster/reload` 或 `SIGHUP` 原子热加载。未配置 `[auth.catalogs]` 与 `default_deny` 时，本地/开发服务端默认开放。启用目录规则或 `default_deny = true` 后，目录在 `system.*`、`SHOW CATALOGS`、`SHOW TABLES`、`SELECT` 与写入上默认**全量拒绝（deny-by-default）**：仅当规则显式授权时才可见/可读/可写（`public = true` 允许已认证调用方查看与读取但不授予写入；`allow_roles` 授予查看与读取；`maintain_roles` 授予 `OPTIMIZE` 维护与查看权限；`write_roles` 授予写入、维护与读取，省略 `write_roles` 时沿用 `allow_roles`，显式设置 `write_roles = []` 时不向任何角色授予写入权限）。角色名称区分大小写。`cluster:admin` 可跳过角色检查，但只读挂载仍禁止写入。

服务端按挂载别名及所有匹配的存储路径前缀检查权限，直接使用路径或覆盖别名同样受限。嵌入方可通过 `ControlPlane::with_table_authorizer` 注册自定义 `TableAuthorizer`。委派目录（如 Iceberg REST `passthrough`）会收到已验证的调用方身份，以支持更细粒度的表级/行级治理。

`tenant` 是调度和可观测性标签，其权重影响资源公平分配。标签本身不提供数据隔离。数据权限由挂载策略和下游目录控制。同一标签下的作业也按 `owner_subject` 区分归属。

## 容器镜像与 Kubernetes / ECS 部署（`deploy/k8s/` & `deploy/ecs/`）

推荐使用带版本标签的发布镜像 `ghcr.io/geeselabs/goosedb:<tag>`（本地源码构建可用 `deploy/compose.local.yaml` 或 `Dockerfile`）：

```sh
docker run --rm -p 8080:8080 ghcr.io/geeselabs/goosedb:v1.0.0-rc1 serve --http 0.0.0.0:8080 --dev-token
docker build --target cabi --output dist .   # 导出 Linux libgoose_dataframe.{so,a} 与 goose.h
```

基于 `debian:bookworm-slim` 的运行镜像以非特权 UID `10001` 运行，暴露 `8080`（Coordinator HTTP 与内置控制台）和 `9001`（Worker RPC）端口。随附的 `deploy/k8s/` 清单与 `deploy/ecs/` AWS ECS 参考清单默认开启 `readOnlyRootFilesystem: true`、`allowPrivilegeEscalation: false`、`/healthz` 与 `/readyz` 探针、`ConfigMap/goose-workspace`（挂载于 `/etc/goose/Goosefile`）以及最小权限密钥挂载：

```sh
kubectl create secret generic goose-auth \
  --from-file=token=/secure/path/to/client-token \
  --from-file=cluster-token=/secure/path/to/cluster-token
export GOOSE_VERSION=v1.0.0-rc1
envsubst '${GOOSE_VERSION}' < deploy/k8s/coordinator.yaml | kubectl apply -f -
envsubst '${GOOSE_VERSION}' < deploy/k8s/worker.yaml | kubectl apply -f -
```

`coordinator.yaml` 同时挂载 `token` 与 `cluster-token`，而 `worker.yaml` 仅挂载 `cluster-token` 并以固定静态池（`replicas: 2`）运行。

在 `4Gi` 内存限额的 Pod 中，省略 `--memory-limit` 时并发阶段共享容器上限 **80%** 的内存池（约 `3.2 GiB` / `3276 MiB`）。请为 `--scratch-dir /scratch` 挂载基于本地磁盘的 `emptyDir`（如 `8Gi`）而非 `Memory` 介质的 `tmpfs`，避免溢写文件挤占容器内存限额。

## Docker Compose 与 AWS ECS

本地或单机多容器联调可直接使用仓库 `deploy/` 目录下的官方模板：

- `deploy/compose.yaml`：直接拉取已发布镜像（`ghcr.io/geeselabs/goosedb:<tag>`），启动 1 个 Coordinator 与 2 个静态 Worker。
- `deploy/compose.local.yaml`：面向本地源码开发的构建覆盖文件。

在 AWS ECS（Fargate 或 EC2）上部署时，可参考 `deploy/ecs/` 下的起始任务定义、`Goosefile.toml` 与 IAM 权限指引，并在服务端 `Goosefile.toml` 中通过 `[auth.<name>]`（`type = "aws_chain"`、`internal = true`）使用 ECS Task Role 访问 S3，避免注入静态 AWS 密钥。
