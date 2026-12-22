---
title: 把同一条 SQL 发到数据所在的集群
description: 在本机用两个终端模拟客户端与远端 Coordinator。检查目录路由，退出 Python 后恢复作业，只取回两行。
source: /guide/local-to-cluster
---

# 把同一条 SQL 发到数据所在的集群

先在 Python 进程内查询五行数据，再把同一条 SQL 交给另一个进程。退出 Python 后，只取两行回本机求和，让完整结果留在远端继续计算。

这次用同一台机器模拟两端，各自挂载内置样例。实际部署时，把 Coordinator 放到能直接访问数据的区域。客户端只需知道目录名和服务地址，无需下载原始文件或启动 Worker。

## 1. 准备服务端目录

目录路由和作业恢复需要当前源码版本。使用 Rust 1.98+ 和 Python 3.10+，在同一份源码的根目录打开两个终端。无需 Docker 或第三方 Python 包。

在**终端一**构建命令行和原生库。服务端把内置数据挂到 `prod`，仅监听本机。等服务启动后，保持这个终端运行。如果本地已有旧版 release 构建，请在终端二用 `GOOSE_LIB_PATH` 指向 `target/debug` 下刚生成的动态库。

```sh
cargo build --locked -p goose-cli -p goose-dataframe
server_dir=$(mktemp -d)
printf '[catalogs.prod]\ntype="sample"\ndataset="tpch"\n' > "$server_dir/Goosefile"
target/debug/goose serve -w "$server_dir/Goosefile" --http 127.0.0.1:8080
```

## 2. 在客户端切换目录

在**终端二**加载这份源码的 Python 包，进入空目录。客户端 `Goosefile` 直接把 `prod` 指向 Coordinator 的 `endpoint`。

```sh
export PATH="$PWD/target/debug:$PATH"
export PYTHONPATH="$PWD/python/src"
cd "$(mktemp -d)"
printf '[catalogs.prod]\ntype="remote"\nendpoint="http://127.0.0.1:8080"\n' > Goosefile
```

在同一终端运行下面的命令。第一次连接直接挂载样例，第二次连接读取客户端的 `Goosefile`。两次查询使用同一个 `query` 变量。

```sh
python3 - <<'PY'
import json
from pathlib import Path
import pygoose

query = "SELECT r_regionkey AS k FROM prod.region ORDER BY k"
with pygoose.connect(workspace='[catalogs.prod]\ntype="sample"\ndataset="tpch"') as db:
    print(db.sql(query).fetchall())

with pygoose.connect(workspace="Goosefile", compute={"http://127.0.0.1:8080": "http://127.0.0.1:8080"}) as db:
    for sql in ["SELECT 1", query]:
        print(db.sql("EXPLAIN PLACEMENT " + sql).fetchone()[0])
    job = db.submit(query)
    Path("job.json").write_text(json.dumps(job.reference))
PY
```

第一行应为 `[(0,), (1,), (2,), (3,), (4,)]`。接下来的两行是客户端在执行前给出的路由判断。

| 语句 | `EXPLAIN PLACEMENT` 的结果 | 执行位置 |
| --- | --- | --- |
| `SELECT 1` | `{"endpoint":null}` | 当前 Python 进程 |
| 读取 `prod.region` | `{"endpoint":"http://127.0.0.1:8080","workspace":{...}}` | 位于 `http://127.0.0.1:8080` 的 Coordinator |

`sql()` 适合直接读取结果。`submit()` 提交后台作业，让 Coordinator 保留结果。上面的 Python 进程已经退出，`job.json` 只保存作业和 Coordinator 的标识。

## 3. 换个进程取回两行

在终端二的同一目录启动新的 Python 进程。

```sh
python3 - <<'PY'
import json
from pathlib import Path
import pygoose

ref = json.loads(Path("job.json").read_text())
with pygoose.connect(workspace="Goosefile", compute={"http://127.0.0.1:8080": "http://127.0.0.1:8080"}) as db:
    job = db.resume("http://127.0.0.1:8080", **ref)
    job.wait(timeout=30)
    print(job.routing_mode, job.routing_reason, job.needed_workers)
    db.register("page", job.preview(2, offset=1))
    print(db.sql("SELECT sum(k) FROM page").fetchone())
    print(job.sql("SELECT count(*) FROM prior").fetchone())
PY
```

| 输出 | 如何理解 |
| --- | --- |
| `LocalScaleUp below_threshold 0` | 这条小查询由远端 Coordinator 自己执行，使用了零个 Worker。 |
| `(3,)` | 跳过第一行，取回 1 和 2，注册为本地表后求和。 |
| `(5,)` | 远端通过 `prior` 对完整的五行计数。 |

恢复作业需要原来的 Coordinator 仍在运行、结果仍保留，并且当前身份有权访问。负载均衡器要把后续请求发回原实例。服务重启或结果过期后，引用失效。

## 4. 用命令行提交同一条查询

继续使用终端二的客户端 `Goosefile`。由于远端目录已经自带 `endpoint`，`goose sql` 不需要额外的客户端配置文件。`--detach` 输出作业 ID，后续命令直接传同一个 `--connect`（或个人 CLI 配置里的 `[connection.<name>]` 别名）即可查看作业并拉取结果。

```sh
query='SELECT r_regionkey AS k FROM prod.region ORDER BY k'
goose sql -w Goosefile -c "EXPLAIN PLACEMENT $query"
job_id=$(goose sql -w Goosefile --detach -c "$query")
goose job --connect http://127.0.0.1:8080 wait "$job_id" |
  python3 -c 'import json, sys; j = json.load(sys.stdin); print(j["progress"]["routing_reason"], j["needed_workers"])'
goose job --connect http://127.0.0.1:8080 result "$job_id" --format jsonl
```

最后会输出五行 JSON。完成后在终端一按 Ctrl+C 停止服务。关闭终端二即可结束这次临时环境。

## 换成自己的数据

- 在服务端 [Goosefile](../reference/workspace-dsl.md) 挂载实际的 Iceberg 或对象存储目录，并授权读取。只有当表名和列名匹配时，示例 SQL 才能原样复用。客户端的本地文件不会自动上传。
- 在客户端配置 [HTTPS 和访问令牌](./cluster/security-and-deployment.md)。`Goosefile` 中可为远端目录绑定 `[auth.<name>]`（`type = "bearer"` 或 `type = "oauth2"`）；Python 可将已认证的远端连接传给 [`compute`](./embed/python.md)；个人 CLI 别名可在 `[connection.<name>]` 下配置 `token_file`。
- 一条远端只读语句只能使用同一个计算目标。混用本地表、不同远端或向远端挂载写入时，客户端会拒绝请求。要与本地数据关联，先像上面一样明确取回所需的行。
- 要在本地 1 个 Coordinator + 2 个 Worker 的静态集群上验证同一条 SQL，请运行 `./deploy/demos/local-to-cluster.sh` 或参阅 [Coordinator 与无状态 Worker](./cluster/coordinator-and-workers.md)。
