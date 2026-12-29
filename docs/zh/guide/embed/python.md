---
title: Python 嵌入（pygoose）
description: 使用零第三方依赖的 pygoose 在 Python 进程内嵌入 GooseDB、通过 Arrow 流交换数据，或连接远端集群。
---

# Python 嵌入（`pygoose`）

使用 `pygoose` 可以在 Python 3.10+ 进程内直接查询文件，也可以通过 HTTP 连接远端 Coordinator。核心包没有第三方 Python 运行时依赖。

## 安装与原生库寻址

从 PyPI 安装预编译平台 Wheel（覆盖 Linux `x86_64`/`aarch64` `glibc >= 2.28`、macOS 14+ Apple Silicon 与 Windows `x86_64` `win_amd64`）。`v1.0` 候选发布期间请加 `--pre`（或使用 `uv pip install --prerelease=allow pygoose`）：

```sh
python3 -m pip install --pre pygoose
```

本地嵌入模式按以下顺序查找原生动态库：环境变量 `GOOSE_LIB_PATH` → Wheel 内置的 `pygoose/_lib/libgoose_dataframe.{so,dylib,dll}` → 源码构建产物 `target/release/` → `target/debug/`。远程 `http(s)://` 连接完全走 Python 标准库，不加载原生动态库。更多源码构建选项请参阅 [安装与构建](../installation.md)。

要使用命名计算连接和作业恢复，请[从同一份源码构建客户端和服务端](../local-to-cluster.md)。

## 进程内查询与零拷贝 DataFrame 交换

### 一次性查询、参数绑定与结果消费

`pygoose.sql(...)` 直接在私有 `:memory:` 会话上执行查询并返回单遍流式 `QueryResult`。调用 `.show()`、`.format_table()` 或在 Jupyter Notebook 中直接渲染 HTML 表格时，已预览的批次会保留在流前缀中，不会消耗后续结果；之后仍可继续调用 `.fetchall()`、`.to_pylist()`、`.to_pydict()` 或零拷贝导出方法：

```python
from decimal import Decimal
import pygoose

# 快速在内存实例上运行查询并打印前 20 行预览
res = pygoose.sql("CALL sample_query('tpch', 6)")
res.show()
print(res.to_pylist())

# 命名参数（$name）与位置参数（$1, $2, ...）均支持数值、Decimal、bytes、日期时间、UUID 与列表
with pygoose.connect() as db:
    out = db.sql(
        """
        SELECT o_orderpriority, COUNT(*) AS orders, SUM(o_totalprice) AS total
        FROM sample.tpch.orders
        WHERE o_orderstatus = $status AND o_totalprice >= $min_price
        GROUP BY 1
        ORDER BY 1
        """,
        params={"status": "F", "min_price": Decimal("100000.00")},
    )
    print(out.schema)
    print(out.to_pydict())
```

直接调用 `Session.sql`、`Session.submit` 或 `Relation` 时，客户端参数校验失败会抛出 `TypeError`、`ValueError` 或 `OverflowError`，而引擎、已关闭句柄与 Coordinator 错误统一抛出 `pygoose.GooseError`（同时继承自 `pygoose.dbapi.DatabaseError` 与 `RuntimeError`）。如需兼容 Python DB-API 2.0（例如配合 `executemany()`、SQLAlchemy 或传统数据库工具），可调用 `db.cursor()` 获取游标，并从 `pygoose.dbapi` 导入 PEP 249 常量与异常层级；`Cursor.execute` 与 `Cursor.executemany` 会将参数绑定与数值越界错误分别映射为 `ProgrammingError` 与 `DataError`。

### 统一惰性 `Relation` 读写

使用 `pygoose.table(name)`、`pygoose.read(source, *, format=None, **options)`（以及会话上的 `db.table`、`db.read`、`db.relation`）可以零依赖构建不可变的惰性查询，自动从路径后缀（含 `.gz`/`.zst`）推断或通过 `format=` 显式指定 Parquet、CSV、TSV、JSON/JSONL 或 `.goose` 格式，并通过 `.write(target, *, format=None, overwrite=True, **options)` 直接落盘：

```python
import pygoose

top_orders = (
    pygoose.table("sample.tpch.orders")
    .filter("o_orderstatus = $status", params={"status": "F"})
    .group_by("o_orderpriority")
    .agg(orders="COUNT(*)", revenue="SUM(o_totalprice)")
    .order_by("revenue DESC")
    .limit(5)
)
top_orders.show()
top_orders.write("./top_orders.parquet")
```

### 与 Arrow、Polars 和 pandas 交换数据

运行下面的示例前，请安装 PyArrow、Polars 和 pandas。`QueryResult` 通过 Arrow C Stream 导出列式批次。在本地嵌入式会话上，既可以用 `db.register(name, obj)` 零序列化导入并持久化注册表名，也可以直接在本地 SQL 的 `FROM` 子句中引用当前 Python 作用域内的 `polars.DataFrame`、`polars.LazyFrame`、`pyarrow.Table` 或 `pandas.DataFrame` 变量（远端 HTTP 会话则使用 `db.register(name, source)`：本地文件路径直接流式上传且不依赖 `pyarrow`，上传 DataFrame 或 Arrow 对象时需安装 `pyarrow` 并序列化为 Arrow IPC 上传）：

```python
import polars as pl
import pyarrow as pa
import pygoose

events = pa.table({
    "id": pa.array([1, 2, 3], type=pa.uint64()),
    "raw": [b"\x01\x02", b"\xff", None],
})
metrics = pl.DataFrame({"id": [1, 2, 3], "latency_ms": [12, 45, 19]})

with pygoose.connect(read_only=True) as db:
    # 1. 显式注册 Arrow / DataFrame 流供多条查询复用
    db.register("events", events)

    # 2. 本地查询也可自动按变量名发现当前作用域中的 metrics DataFrame
    joined = db.sql("""
        SELECT e.id, OCTET_LENGTH(e.raw) AS payload_bytes, m.latency_ms
        FROM events AS e
        JOIN metrics AS m USING (id)
        ORDER BY e.id
    """)

    df_polars = joined.to_polars()
    tbl_arrow = db.sql("SELECT * FROM events").to_arrow()
    df_pandas = db.sql("SELECT * FROM events").to_pandas()
```

导入时，Arrow 字典编码列保留原始语义，嵌套 `List`/`Struct`/`Map` 自动映射为 GooseDB `Variant`，时间戳统一归一化为 UTC 微秒。

## `Session` 限额、派生会话与 `apply_workspace`

向 `connect` 或 `apply_workspace` 传入文件路径时，本地挂载和凭据文件的相对路径以 `Goosefile.toml` 所在目录为基准；直接传入内联 TOML 文本或 Python `dict` 时，以当前工作目录为基准。向现有会话加载文件也遵循 [Goosefile 声明规则](../../reference/workspace-dsl.md)。

在服务端或多线程宿主应用中，`pygoose.connect(...)` 返回嵌入式 `Session`，可通过 `db.fork(...)`（别名 `db.session(...)`）派生多个写时复制（Copy-on-Write）并发子会话。所有子会话共享底层对象缓存与加权公平队列（WFQ）调度器，但各自拥有独立的临时表、工作区覆盖层、租户权重与内存上限：

```python
import pygoose

with pygoose.connect(
    workspace={"defaults": {"catalog": "sample.tpch"}},
    memory_limit_bytes=1024 * 1024 * 1024,  # 实例默认单查询内存上限 1 GiB
    num_threads=4,
    scratch_dir="./goose-scratch",   # 不传则保持零本地磁盘写入
    allow_local_paths=True,
    read_only=False,
    tenant_id="etl",
) as db:
    # 注意：apply_workspace 会整体替换当前会话的工作区（而非合并），
    # 因此如需保留默认 catalog，请在同一份配置中一并声明
    db.apply_workspace('[defaults]\ncatalog = "sample.tpch"')

    # 派生受限只读子会话：禁止 DDL/DML 写入并强制启用远端非受信工作区安全策略
    with db.fork(
        read_only=True,
        memory_limit_bytes=256 * 1024 * 1024,
        tenant_id="dashboard",
    ) as reader:
        rows = reader.sql("SELECT * FROM sample.market.trades LIMIT 5").fetchall()
        print(reader.tenant_id, reader.progress())
```

- **线程安全控制**：`session.cancel()` 与 `session.progress()` 均为无锁线程安全调用，可从另一工作线程随时读取阶段进度（`phase`、`current_stage`、`splits_done`、`rows_scanned`、`bytes_scanned`、`spilled_bytes`）或取消慢查询。
- **不可变租户边界**：`tenant_id`（`1..=128` 位 ASCII 字符，默认 `"default"`）只能在创建会话时设定，SQL 与 `apply_workspace` 无法篡改。详见 [Goosefile（`Goosefile`）](../../reference/workspace-dsl.md) 与 [缓存、内存预算与外部落盘](../caching-and-spill.md)。

## 同一个连接中切换计算位置

如果想在本机从头跑一遍，请看[从本地到集群](../local-to-cluster.md)。此处的目录路由和作业恢复使用当前源码中的 Python 包、原生库和 Coordinator。

连接共享集群时，将示例域名换成实际的 HTTPS 地址，并设置 `SG_TOKEN`。服务端需要同名的 `prod` 目录，使用 `[catalogs.prod]\ntype="sample"\ndataset="tpch"` 可以复现下面的计数。客户端的挂载也可以写入 [Goosefile](../../reference/workspace-dsl.md)。

```python
import os
import pygoose

SG_URL = "https://sg.example.com"

def connect():
    sg = pygoose.connect(SG_URL, token=os.environ["SG_TOKEN"])
    return pygoose.connect(
        workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{SG_URL}"',
        compute={SG_URL: sg},
    )

with connect() as db:
    print(db.sql("SELECT 1").fetchone())
    job = db.submit("SELECT r_regionkey AS k FROM prod.region ORDER BY k")
    reference = job.reference

with connect() as db:
    job = db.resume(SG_URL, **reference)
    db.register("page", job.preview(2, offset=1))
    print(db.sql("SELECT sum(k) FROM page").fetchone())     # (3,)
    print(job.sql("SELECT count(*) FROM prior").fetchone())  # (5,)
```

`sql()` 流式读取结果。要保留结果，使用 `submit()`。保存引用时只需要任务编号和 Coordinator 标识。恢复需要原 Coordinator 仍在运行、结果未过期且当前身份有权访问。后续 SQL 将结果视为 `prior` 表，受服务端输入行数和字节限制。

## 连接远端集群与 `Job` 剖析属性

向 `pygoose.connect(...)` 传入 `http://` 或 `https://` 地址即可返回远端 `Session`（支持 `token`、`workspace`、`tenant_id`、`timeout`、`tls_ca_file` 与自定义 `ssl_context`）。同步调用 `db.sql(...)` 会直接流式拉取 Arrow IPC 结果；调用 `db.submit(...)` 则异步提交查询并返回 `Job` 句柄：

```python
import os
import pygoose

with pygoose.connect(
    "http://127.0.0.1:8080",
    token=os.environ.get("GOOSE_TOKEN", "goose-dev-token"),
    workspace={"defaults": {"catalog": "sample.tpch"}},
    timeout=30,
) as cluster:
    # 可按次指定 stage_execution_mode: "auto" | "interactive" | "batch"
    job = cluster.submit(
        "SELECT l_returnflag, COUNT(*) AS n FROM lineitem WHERE l_shipdate <= $cutoff GROUP BY 1",
        params={"cutoff": "1998-09-02"},
        stage_execution_mode="interactive",
    )

    # 长轮询等待完成（在 wait 期间按下 Ctrl-C 会在重新抛出前同步尽力发送 DELETE 取消请求，不保证服务端必然取消）
    job.wait(timeout=15)

    print(
        f"state={job.state} elapsed={job.elapsed_ms}ms "
        f"queue={job.queue_ms}ms wall={job.wall_ms}ms "
        f"scanned={job.bytes_scanned}B"
    )
    if job.profile is not None:
        print("operator profile keys:", list(job.profile.keys()))

    job.result().show()
```

远程 `Job` 在轮询或 `job.wait()` 完成后提供以下计时、扫描量与剖析只读属性（在 Jupyter Notebook 中直接输出 `job` 对象也会以 HTML 表格渲染这些指标）：

| `Job` 属性 / 方法 | 说明 |
| --- | --- |
| `job.job_id` / `job.state` | 作业 ID 与当前状态（`QUEUED`、`RUNNING`、`SUCCEEDED`、`FAILED`、`CANCELLED`） |
| `job.stage_execution_mode` | 实际生效的分布式执行模式（`auto`、`interactive` 或 `batch`） |
| `job.elapsed_ms` | 从作业提交时刻到结束（或当前时刻）的端到端总耗时（毫秒） |
| `job.queue_ms` | 在 Coordinator 调度队列中等待资源准入的排队耗时（毫秒） |
| `job.wall_ms` | 查询进入执行阶段后的引擎墙钟执行耗时（毫秒） |
| `job.bytes_scanned` | 作业累计扫描字节数（综合进度快照与终态记录） |
| `job.profile` | Coordinator 返回的算子级白盒执行剖析字典（未采集时为 `None`） |
| `job.progress()` / `job.wait(timeout=None)` | 立即拉取最新进度字典，或通过受限长轮询等待进入终态 |
| `job.result()` / `job.cancel()` | 拉取 Arrow IPC `QueryResult` 结果流，或向 Coordinator 发送取消请求 |

本地嵌入式 `Session` 同样支持 `db.submit(...)` 在后台线程异步运行查询，保持统一的 `wait()`、`progress()`、`cancel()` 与 `result()` 调用方式。完整符号签名与异常说明请参阅 [Python API 参考 (EN)](../../../reference/clients/python.md)。
