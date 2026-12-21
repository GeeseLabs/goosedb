---
title: 内置示例数据集
description: GooseDB 内置只读 sample Catalog（tpch、telemetry、market）的表结构、30 条内置分析查询、数据物化与大规模 cargo x tpchgen 生成器用法。
---

# 内置示例数据集

每个 GooseDB 会话在启动时都会默认挂载只读的 `sample` 数据目录（`Catalog`），内置 `tpch`、`telemetry` 与 `market` 三个无状态按需生成数据集以及 30 条分析查询。所有内置表均支持 $O(1)$ 分片寻址、投影列裁剪、$O(1)$ 的 `COUNT(*)` 快路径以及扫描字节预算控制，在单线程、多线程与分布式 Worker 上生成的行严格一致。

## 数据集与表结构概览

内置生成器使用固定默认随机种子 `0x5450_4348_3230_3236`（十进制 `6075429874681524790`），默认比例因子 `sf = 0.01`，合法范围为 `0.0..=1_000.0`（`sf = 0` 生成 0 行）。

| 数据集（Schema） | 包含的 `Catalog` 表 | 默认 `sf` | 总行数（`sf = 1.0`） | 总行数（`sf = 0.01`） | 内置查询编号 |
| --- | --- | ---: | ---: | ---: | --- |
| `sample.tpch` | `region`, `nation`, `supplier`, `customer`, `part`, `partsupp`, `orders`, `lineitem` | `0.01` | `8,660,030` | `86,630` | `1..=22` |
| `sample.telemetry` | `users`, `sessions`, `events` | `0.01` | `1,300,000` | `13,000` | `1..=4` |
| `sample.market` | `instruments`, `quotes`, `trades` | `0.01` | `1,250,064` | `12,564` | `1..=4` |

### `sample.tpch`（标准关系型星型/雪花关联）

所有列均为非空（`NOT NULL`），使用精确类型 `DECIMAL(15, 2)`、`DATE`、`INT64`、`INT32` 与 `UTF8`：

| 表名 | 行数（`sf = 1.0`） | 行数（`sf = 0.01`） | 说明 |
| --- | ---: | ---: | --- |
| `region` / `nation` | `5` / `25` | `5` / `25` | `sf > 0` 时行数恒定 |
| `supplier` / `customer` | `10,000` / `150,000` | `100` / `1,500` | 按国家分层均匀分布；约 1/3 客户无历史订单 |
| `part` / `partsupp` | `200,000` / `800,000` | `2,000` / `8,000` | `sf >= 0.0004` 时每个零件对应 4 家供应商 |
| `orders` / `lineitem` | `1,500,000` / `6,000,000` | `15,000` / `60,000` | 订单日期 `1992-01-01..=1998-08-02`；每单含 `1..=7` 条明细 |

### `sample.telemetry`（半结构化 `Variant` 与会话分析）

适合验证半结构化 JSON/`Variant` 路径提取、`UNNEST` 展开与 `PIVOT` 透视查询：

- **`users`**（`50,000 * sf` 行）：`user_id INT64`、`signup_ts TIMESTAMP`、`country UTF8`、`attributes VARIANT`。
- **`sessions`**（`250,000 * sf` 行）：`session_id BINARY`、`user_id INT64`、`session_start TIMESTAMP`、`duration_ms UINT32`、`device UTF8`。
- **`events`**（`1,000,000 * sf` 行）：`event_id INT64`、`session_id BINARY`、`event_ts TIMESTAMP`、`event_type UTF8`、`status_code UINT16`、`latency_ms UINT32`、`payload VARIANT`。

### `sample.market`（时序行情与微秒级撮合）

报价与成交表均按时间戳严格有序，适合测试时序关联 `LEFT ASOF JOIN` 与窗口过滤 `QUALIFY`：

- **`instruments`**（`sf > 0` 时固定 `64` 行）：`instrument_id INT32`、`symbol UTF8`、`venue UTF8`。
- **`quotes`**（`1,000,000 * sf` 行，按 `quote_ts` 排序）：`quote_ts TIMESTAMP`、`instrument_id INT32`、`bid DECIMAL(18, 4)`、`ask DECIMAL(18, 4)`、`bid_size UINT32`、`ask_size UINT32`。
- **`trades`**（`250,000 * sf` 行，按 `trade_ts` 排序）：`trade_ts TIMESTAMP`、`instrument_id INT32`、`price DECIMAL(18, 4)`、`quantity UINT32`、`side UTF8`。

## 直接查询与自定义比例挂载

无需任何准备工作即可直接查询 `sample.<dataset>.<table>`、调用内置查询过程或使用表函数动态指定 `sf` 与 `seed`：

```sh
goose "CALL sample_query('tpch', 6)"
goose "CALL sample_query('telemetry', 1)"
goose "CALL sample_query('market', 1)"
goose "sample://tpch?sf=0.1" "CALL sample_query('tpch', 6)"
```

在 SQL 中也可以浏览所有内置查询文本或按需扫描任意比例尺单表：

```sql
SELECT * FROM sample_datasets();
SELECT dataset, query_nr, title FROM sample_queries('market');
SELECT query_nr, query FROM sample_queries('tpch') WHERE query_nr = 6;

SELECT COUNT(*) FROM sample('tpch', 'lineitem', sf = 0.05);
SELECT symbol, venue FROM sample('market', 'instruments', sf => 0.01, seed => 42) LIMIT 5;
```

如需在整个会话中固定更大的比例因子，可在 `Goosefile` 中挂载 `sample` 类型 `Catalog`：

```toml
[catalogs.bench]
type = "sample"
dataset = "tpch"
sf = 1.0
seed = 42

[defaults]
catalog = "bench"
```

## 物化到本地存储（`CALL load_sample`）

当你需要测试真实磁盘或对象存储上的 Parquet、Iceberg、CSV、JSONL 或 `.goose` 读写性能时，可使用 `CALL load_sample` 将生成数据物化为物理表，返回 `(table_name, rows, format, bytes, status)` 汇总结果：

```sql
-- 将 SF0.1 的 TPC-H 八张表写入本地 .goose 数据库
CALL load_sample('tpch', 0.1, location = './tpch_sf01.goose');

-- 仅将指定两张表导出为本地 Parquet 文件目录
CALL load_sample('tpch', 0.01, tables = ('region', 'nation'), format = 'parquet', location = './out_parquet');

-- 在本地会话内存中加载临时表（注意：无状态 goose serve 拒绝 temp = true）
CALL load_sample('telemetry', sf = 0.05, temp = true);

-- 将 market 数据集以覆盖模式写入 .goose 文件
CALL load_sample('market', 0.01, location = './market.goose', overwrite = true);
```

两个过程均支持 `key = value` 或 `key => value` 命名参数，常用选项包括 `sf`（别名 `scale_factor`）、`seed`、`tables`、`format`（`'goose'`、`'parquet'`、`'iceberg'`、`'csv'`、`'jsonl'`、`'temp'`）、`location`、`catalog`、`schema`、`prefix`、`suffix`、`overwrite` 与 `if_not_exists`。

## 生成大规模本地 TPC-H Parquet 数据（`cargo x tpchgen`）

如需生成 `SF1` 至 `SF1000` 规模的标准或倾斜分布 Zstandard Parquet 测试集，请使用工作区内置的 `cargo x tpchgen` 生成器。

> [!NOTE]
> `cargo x tpchgen` 是 GooseDB 仓库的开发构建子命令（`xtask`），并非 `goose` CLI 二进制的子命令，**必须在克隆的 GooseDB 源码仓库根目录下通过本地 Rust 工具链运行**。

在源码仓库根目录下指定全新的输出文件目录运行：

```sh
# 生成标准均匀分布的 SF1 TPC-H Parquet 数据集与 JSON 清单
cargo x tpchgen --sf 1 --out /tmp/tpch-sf1

# 生成带 Zipfian 客户偏斜（s = 1.2）且与市场分部关联（BUILDING 占热门分位）的倾斜测试集
cargo x tpchgen --sf 1 --zipf 1.2 --seed 42 --correlate --out /tmp/tpch-skew
```

支持的比例因子范围为 `0.001..=1000`。对于超大规模数据集，可以在多台机器或多个进程中使用相同参数并指定 `--part 1 --parts N` 至 `--part N --parts N` 并行分片生成（其中分片 `1` 负责生成固定大小的 `nation` 与 `region` 表），跨所有分片文件目录联合读取的结果与单进程生成完全一致。
