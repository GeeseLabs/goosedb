---
title: 接入弹性算力服务
description: 首次远端读取时按需获取 Coordinator，恢复已有作业，并独立控制 Worker 扩缩容。
source: /guide/cluster/provisioning
---

# 接入弹性算力服务

嵌入式客户端读到远端目录时才需要 Coordinator。Coordinator 可以自己执行查询，也可以按负载申请 Worker。这两步使用独立的接口和权限。

| 操作 | 谁来处理 | 使用的凭据 |
| --- | --- | --- |
| 提交新的远端查询 | 客户端调用 `ComputeProvider.acquire()` 查找或启动 Coordinator | 返回的会话携带查询令牌 |
| 恢复已提交的作业 | `attach(coordinator_id)` 只查找原实例，禁止拉起替代实例或重放 SQL | 原作业所有者的身份 |
| 调整 Worker 数量 | 运维侧通过 `WorkerController` 调用 Worker 提供方 | 读取计划的管理员令牌和独立的基础设施凭据 |

## 在本机运行共享 Flock

[Flock](../../architecture/compute-control-plane.md) 是共享的托管计算池，把**算力运维**与**客户端使用**彻底分开：运维/平台负责启停、定容和弹性扩缩容；任意一只本地 Goose（CLI 或 Python）随时可以加入一个 Flock 执行查询、预览或二次钻取保留结果，用完即离开，不绑死计算池生命周期。

本机开发或单机隔离时，可以用 `goose flock` 管理一个共享本地 Flock：

```sh
cargo build --locked --bin goose
export GOOSE_BIN="$PWD/target/debug/goose"
export PYTHONPATH="$PWD/python/src"
"$GOOSE_BIN" flock profiles

# 运维侧：按物理资源上限（或推荐 --profile dev）启动共享本地 Flock
"$GOOSE_BIN" flock up analytics --threads 2 --memory-limit 2GiB --idle-exit-secs 300s

# 用户 / Agent 侧：随时加入、后台提交、分页预览、二次查询，用完直接离开
ref=$("$GOOSE_BIN" --connect flock://analytics --detach --format json "SELECT x, x * 2 AS d FROM range(0, 20) t(x) ORDER BY x")
"$GOOSE_BIN" job --connect flock://analytics preview 1 --limit 5 --format json
"$GOOSE_BIN" --connect flock://analytics --input prior=1 "SELECT count(*), sum(d) FROM prior"

# 运维侧：查看状态或提前停止
"$GOOSE_BIN" flock status analytics
"$GOOSE_BIN" flock down analytics
```

运维侧配置一个 Flock 只需回答两个问题：**物理资源上限**（`--threads`、`--memory-limit`，或选用推荐 `--profile`：`dev`/`small`/`medium`/`large`，以及 `--max-workers`）和**是否弹性扩缩**（固定常驻设 `--min-workers == --max-workers` 与 `--idle-exit-secs 0`；弹性按需扩缩与空闲回收设 `--min-workers < --max-workers` / `--idle-exit-secs > 0`）。客户端永远不传规格参数。本机提供方按 `1 Coordinator + max_workers` 校验宿主机可用 CPU 和可检测内存，执行上限不预留物理资源。

```python
import pygoose
from pygoose import compute

print(compute.profiles())
with pygoose.Flock("analytics", profile="dev") as pool:
    with pygoose.connect(flock=pool) as db:
        job = db.submit("SELECT sum(x) FROM range(0, 34000000) t(x)")
        print(job.preview(limit=5).fetchall())  # [(577999983000000,)]
        print(pool.describe())
        ref = job.reference
    # 另一只 Goose 随时加入同一个 Flock，恢复作业或显式把有界结果拉回本地表
    with pygoose.connect(flock="analytics") as db, pygoose.connect() as local:
        resumed = db.resume(**ref)
        resumed.to_local(local, "summary", max_bytes=1 << 20, max_rows=1000)
        print(local.sql("SELECT * FROM summary").fetchone())
print(pool.describe().state)  # Closed
```

关闭连接会话不会停止共享 Flock。首条查询按需启动只读 Coordinator，空闲超时（Python 默认 60 秒，`goose flock up` 默认 300 秒）后自动退出回收。新查询可重新唤醒，恢复作业只能访问原 Coordinator 仍保留的结果。

要按目录路由，使用 `pygoose.flock.LocalProvisioner(workspace="Goosefile")` 指定服务端工作区。把它作为 `provider` 传给 Flock，再把计算组放入下节的连接映射。

## 按需获取 Coordinator

在 Python 中，将提供方绑定到客户端 Goosefile 中远端目录的 `endpoint` URL。下面的例子在首次远端查询时连接已有服务。把服务的 HTTPS 地址放在 `GOOSE_CONNECT`，只读令牌文件的路径放在 `GOOSE_TOKEN_FILE`。服务端需提供含有 `region` 表的 `prod` 目录，可用 `[catalogs.prod]\ntype="sample"\ndataset="tpch"` 试跑。

```python
import os
from pathlib import Path
import pygoose
from pygoose.compute import OnDemandCompute

endpoint = os.environ["GOOSE_CONNECT"]

def open_reader():
    path = Path(os.environ["GOOSE_TOKEN_FILE"])
    return pygoose.connect(endpoint, token=lambda: path.read_text().strip())

with OnDemandCompute(open_reader) as pool:
    options = dict(
        workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{endpoint}"',
        compute={endpoint: pool},
    )
    with pygoose.connect(**options) as db:
        print(db.sql("SELECT 1").fetchone())  # 本地执行，不读取凭据
        ref = db.submit("SELECT count(*) FROM prod.region").reference
    with pygoose.connect(**options) as db:
        print(db.resume(endpoint, **ref).result().fetchone())  # 示例数据返回 (5,)
```

如果需要临时算力，可以将 `open_reader` 换成一个上下文管理器，负责启动进程、等待就绪、交付查询会话，在退出时回收进程。多个会话并发发起首次查询时只启动一次。关闭嵌入式数据库不会关闭提供方，读取结果之前请保留外层上下文。

这个提供方在当前进程中管理一个实例。需要跨进程查找实例时，按[接口说明](../../../reference/clients/python.md#catalog-placement)实现两个方法。作业引用只包含作业 ID 和 Coordinator ID。原实例重启或结果被淘汰后，引用就会失效。

用带 `query:read` 权限的[只读令牌](./security-and-deployment.md)读取服务端目录时，写出完整表名。覆盖工作区设置（例如 `use prod`）需要 `workspace:override` 权限。每次 HTTP 请求前都会调用令牌函数，可以为同一身份轮换凭据。基础设施凭据和 Worker 注册密钥留在运维侧。

## 先在本机验证

使用同一份源码、Rust 1.98+ 和 Python 3.10+。在仓库根目录打开三个终端。也可以用 `python3 scripts/verify-provisioning.py` 自动验证冷启动、热复用和回收，运行前先构建 CLI。

**终端一**启动本机 Coordinator。下面把本地扫描估算上限设为 4 MiB，确保示例查询会等待 Worker。

```sh
cargo build --locked --bin goose
target/debug/goose serve --http 127.0.0.1:8080 --threads 1 \
  --max-workers 2 --idle-ttl-secs 5 --max-local-scan 4MiB
```

**终端二**启动外部控制器。服务端沿用默认的 `manual` 模式，控制器每半秒读取一次计划。控制器单独限制最多启动两个子进程。

```sh
python3 scripts/local_provisioner.py --max-workers 2
```

**终端三**提交查询。生成的 3,400 万个整数按每个 Worker 约 256 MiB 的目标需要两个 Worker。求和结果应为 `577999983000000`。

```sh
target/debug/goose sql --connect http://127.0.0.1:8080 \
  "SELECT SUM(x) FROM range(0, 34000000) t(x)"
curl -fsS http://127.0.0.1:8080/api/v1/cluster/autoscaler
```

在终端二观察进程数和健康 Worker 数。进程先启动，注册完成后才可用。空闲满五秒且租约全部释放后，进程数应回到零。再次提交查询即可重新扩容。用完先停止控制器，再停止 Coordinator。

这是单机示例。控制器只管理自己启动的进程，退出时会清理子进程。服务端启用认证时，在控制器环境设置 `GOOSE_TOKEN` 和 `GOOSE_CLUSTER_TOKEN_FILE`。Worker 只使用内部集群凭据。

## 在本地 Kubernetes 验证

用真实的 Worker Pod 运行上面的查询。准备 Python 3.10+、`kubectl` 和 API 地址指向回环接口的本地集群。清单中每个 Worker 申请 4 核 CPU 和 4 GiB 内存，Coordinator 另需 0.25 核 CPU 和 256 MiB 内存。

使用 OrbStack 时，在仓库根目录构建镜像并显式指定本地上下文。使用其他本地集群时，先把镜像加载到节点上，再替换上下文名称。测试期间禁止拉取镜像。

```sh
docker --context orbstack build -t goose:local .
python3 scripts/verify-k8s-provisioning.py --context orbstack
```

观察两轮输出，每轮应依次出现 `pool_lease`、`warm_lease` 和 `worker_pods=0`。两个 Worker 都要完成两次查询的计算分片。第二轮复用槽位名，Pod UID 必须更新。测试把本地扫描估算上限设为 4 MiB，空闲时间设为 3 秒。

脚本生成凭据，将 Coordinator 端口转发到本机回环地址。运行时需要创建临时命名空间的权限，退出时需要删除该命名空间的权限。控制器在本机运行，按模板逐个创建 Worker Pod，无需安装 KEDA。

控制器先等 Coordinator 确认 Worker 已排空，再按 UID 校验并删除 Pod。这些 Pod 跳过 Deployment 在关闭前的 5 秒等待，保留正常的终止宽限期。正在退出的 Pod 仍占用槽位，直到 Kubernetes 确认其消失。

## 按服务能力选择接口

| 算力服务支持的操作 | 接入方式 |
| --- | --- |
| 设置副本总数 | 用 [容量计划](../../../reference/api/protocols-and-console.md) 中的 `desired_workers` 作为目标总数。接入前确认平台能够在终止实例前完成排空。 |
| 启动或停止指定实例 | 读取 `GET /api/v1/cluster/autoscaler`。每个实例运行一个 Worker，通过下表中的三个操作管理实例。 |
| 接收 webhook | 用通知唤醒控制器，每次重新拉取计划。保留周期轮询，因为任务结束或实例启动失败时，目标总数可能不变。 |

每个池只运行一个有写权限的控制器。计划接口需要 `cluster:admin`。将请求路由到同一 Coordinator。收到 HTTP 409 或无法读取计划、实例清单时，停止本轮变更。保留已有实例，恢复连接后重新读取。Coordinator 重启后会有新标识，接管旧实例需要明确的归属策略。

## 实现单实例适配器

可用任意语言实现控制器。当前源码的 `pygoose.provisioning` 提供了参考实现，仅使用 Python 标准库。把管理员连接、实现 `WorkerProvider` 的对象和停止事件传入下列函数。示例限制八个实例，每两秒检查一次。

```python
from pygoose.provisioning import WorkerController

def run_controller(admin, provider, stopping):
    controller = WorkerController(admin, provider, max_workers=8)
    while not stopping.is_set():
        controller.reconcile()
        stopping.wait(2)
```

| 操作 | 适配器的职责 |
| --- | --- |
| `inventory(coordinator_id)` | 只返回本池拥有的 `Allocation`。从创建请求被接受到实例彻底消失都要计入清单，包括启动中、尚未注册和正在终止的实例。 |
| `ensure_worker(coordinator_id, slot)` | 以池、Coordinator 和槽位为键幂等创建。启动时传入唯一的 `goose worker --id` 和预先配置的 `--join` 地址。实例替换后分配新 ID。 |
| `release_worker(coordinator_id, allocation, generation)` | 核对归属及不可复用的实例标识，只停止本次授权的实例。重复停止或实例已消失时返回成功。 |

控制器将启动中的实例与已注册的 Worker 按 ID 去重。其他来源的健康 Worker 也能满足需求，但控制器只释放自己拥有的实例。正在终止的实例仍占用容量上限。只有 `releasable=true` 才表示当前注册已排空，且没有活跃任务、查询租约或维护租约。

生产适配器需要记录已接受但尚未出现在云端清单的请求，并处理启动超时、失败和控制器重启。调用超时后，用原键重试。新一轮先获取最新计划和完整清单。参考 [Python 接口](../../../reference/clients/python.md) 和[调度原因](./coordinator-and-workers.md)。
