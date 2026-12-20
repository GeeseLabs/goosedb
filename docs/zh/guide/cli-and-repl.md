---
title: CLI 与交互式 REPL
description: goose 命令行工具的 7 个子命令概览、管道与输出模式、--cache-dir 默认 sql 作用域及交互式终端 REPL 用法。
---

# CLI 与交互式 REPL

`goose` 单体可执行文件集成了本地进程内查询、交互式终端 REPL、远程异步作业管理、离线 `Goosefile` 校验以及无状态集群节点启动能力。本地模式直接在当前进程内执行 SQL（`Ctrl-C` 立即取消）；传入 `--endpoint` 或设置 `GOOSE_ENDPOINT` 时则通过 Arrow IPC 连接远程 Coordinator。

## 7 个子命令与位置简写

直接运行 `goose` 可在终端中直接进入交互式 SQL REPL（或执行管道传入的 SQL）；运行 `goose --help` 可查看全部子命令概览与示例，所有子命令均支持 `-h`/`--help` 与 `-V`/`--version`。

| 子命令 | 作用 |
| --- | --- |
| `goose sql` | 非交互式执行 SQL 语句或脚本，或打开本地/远程交互式终端 REPL |
| `goose serve` | 启动无状态 HTTP Coordinator，暴露 `/api/v1/*`、`/metrics` 与离线 Web Console |
| `goose worker` | 作为无状态直连 TCP Worker 注册并加入 Coordinator 集群 |
| `goose perf` | 在独立子进程中采样单条查询的线程时间线与 CPU 栈，或将已有采样导出为 HTML/SVG |
| `goose config` | `goose config show` 展示当前生效的客户端配置及其来源层级（自动隐藏令牌明文） |
| `goose job` | 管理远程后台作业（`ls`、`show`、`wait`、`cancel`、`result`） |
| `goose workspace` | 创建、检查、预览、比较和保存 `Goosefile` |

当第一个参数不是子命令时，`goose` 会自动补入 `sql` 子命令并识别本地 `.goose` 数据库、文件目录、`sample://` 或远端对象存储 URI 简写：

```sh
goose "CALL tpch(6)"                                                  # 进程内执行单条 SQL
goose app.goose "SELECT COUNT(*) FROM daily_events"                   # 打开或创建 .goose 数据库后执行
goose --endpoint http://127.0.0.1:8080 --token "$TOKEN" "CALL tpch(6)" # 提交至远程 Coordinator
goose workspace check                  # CI 离线校验 Goosefile
```

### 远程后台作业（`--detach` 与 `goose job`）

连接远程 Coordinator 时，`goose sql --detach` 会在服务端接收语句后立即向 `stdout` 输出作业引用并退出，随后可在任意终端通过 `goose job` 追踪状态或拉取结果：

```sh
export GOOSE_ENDPOINT=http://127.0.0.1:8080
export GOOSE_TOKEN=goose-dev-token

job_id=$(goose sql --detach "CALL tpch(6)")
goose job wait "$job_id"
goose job result "$job_id" --format jsonl
```

通过命名连接或 Flock 提交时，`--detach` 输出 `<connection>:<job_id>`，后续命令无需再传连接参数。`@last` 指最近一次提交，`--tag` 为提交命名。用 `goose job sql` 在 Coordinator 上二次查询保留结果，或用 `job('<ref>')` 读取本地缓存的 `.goose` 副本并与本地数据关联：

```sh
goose sql --flock analytics --detach --tag daily "SELECT region, sum(amount) AS total FROM sales GROUP BY 1"
goose job wait @daily
goose job sql @daily "SELECT count(*) FROM prior"
goose sql -c "SELECT * FROM job('@daily') JOIN targets USING (region)"
```

### 非交互式 SQL 的耗时摘要

若未显式配置代理模式，非交互式 SQL 会检测 `CODEX_CI` 等环境变量。非空且值不是 `0`、`false`、`off` 或 `no`（忽略大小写）时会启用代理模式，可能在标准错误流输出 `[goose] elapsed=…` 摘要。`--no-timing` 只控制常规计时。脚本可用 `goose sql --no-agent --format jsonl -c 'SELECT 1 AS n' > rows.jsonl` 关闭代理模式，只保存标准输出，并保留错误提示。

## 管道输入、输出格式与退出码

`goose sql` 在交互式终端默认输出带列类型副标题的 Unicode 表格（`box`），在管道或文件重定向时自动切换为无宽度截断的 `table`，并可通过 `--format` 显式指定 `box`、`table`、`markdown`、`json`、`jsonl`（别名 `ndjson`）、`csv`、`tsv` 或 `line`：

```sh
# 从 stdin 流式读取 CSV（最多缓冲 64 MiB，自动识别 .gz/.zst）并输出 JSON Lines
printf 'id,amount\n1,125\n2,340\n' | goose sql -c "SELECT * FROM read_csv('-')" --format jsonl

# 从标准输入读取多语句 SQL 脚本并以 RFC 4180 CSV 导出
goose sql -f - --format csv < report.sql > report.csv
```

- **退出码**：`0` 表示成功（或下游管道如 `| head` 提前关闭）；`1` 表示 SQL、认证、配置或网络错误；`2` 表示命令行参数错误；`130` 表示非交互式执行收到 `SIGINT`（`Ctrl-C`）。
- **源码级错误定位**：当 SQL 存在语法或类型绑定冲突时，CLI 会在 `stderr` 打印原始行号与宽字符对齐的下划线标注（涉及凭证字面量时仅报告位置，不回显 SQL 原文）。

## 配置优先级与 `--cache-dir` 默认 `sql` 作用域

本地 `goose sql` 默认按顺序自动发现当前文件目录下的 `./Goosefile`  或其 TOML、YAML、JSON 变体（`--no-workspace` 可禁用自动发现；远程 SQL 与 `goose serve` 绝不隐式加载 `./Goosefile`，须显式传入 `-w Goosefile`）。

客户端配置按以下顺序叠加（后者覆盖前者）：内置默认值 → `/etc/goose/config.toml` → `~/.config/goose/config.toml` → `./goose.toml` → `--config FILE` → `GOOSE_*` 环境变量 → 命令行参数。你可在用户配置文件中声明命名连接并通过 `goose sql --connection prod` 切换，并用 `goose config show` 核对实际生效值：

```toml
[execution]
threads = 4

[connection.prod]
endpoint = "https://goosedb.example.com"
token_file = "prod.token"
```

默认情况下，`goose sql` 不向本地磁盘写入任何缓存或落盘文件。启用 `--cache-dir <DIR>`（或通过 `--scratch-dir <DIR>` 自动派生 `<DIR>/cache`）后，`goose sql` 默认使用 **`sql` 作用域**，将元数据缓存与列块缓存隔离存放在 `<DIR>/sql/` 子目录（包含 `metadata.cache` 与 `blocks.cache`）下，避免与同机运行的 Worker 或嵌入式数据库实例互相驱逐缓存。内存配额与双层缓存细节详见 [缓存、内存预算与外部落盘](./caching-and-spill.md)。

## 交互式 TUI REPL

在交互式终端直接运行 `goose`（或 `goose sql`）即可进入默认 **Inline（非全屏）** TUI REPL；当 `stdin` 为管道或脚本重定向时，CLI 仍按纯文本流式执行并兼容全部点命令。

- **终端原生滚动流与精致内联展示**：默认不进入 Alternate Screen、不劫持鼠标，终端自带滚轮翻页和鼠标拖选复制完全自然可用，退出后结果依然保留在终端历史中。每条查询将语法高亮 SQL、细线表格、列类型副标题、耗时与扫描字节写入原生滚动流；执行中在提示符上方实时刷新扫描进度条与 CPU 波形（`Ctrl+C` 立即取消而不退出）。
- **自然 REPL 提示符与逐级展开补全**：完整 SQL（`;` / `\G` 结尾）或点命令按 `Enter` 直接执行，未写完自动续行（`Shift+Enter` / `Alt+Enter` 强制换行）。输入 `.`、`表名.` 或按 `Tab` 唤出浮动补全菜单，按层级逐步展开（`catalog.` → `schema.` → `table` → `column`、目录路径与 `.set` 键值；按 `→` / `Enter` 展开下一级，按 `←` 返回上一级）；行尾自动展示历史灰色提示（`Right` / `End` 采纳），`Up` / `Down` 翻历史，`Ctrl+R` 模糊搜索 `~/.goose_history`（`0600` 权限）。
- **按需展开的内联面板与明暗主题自适应**：启动时自动检测终端背景明暗（OSC 11 / `COLORFGBG`）以匹配 **Paper Light** 或 **Studio Dark** 主题（默认保留终端原生背景，随时可按 `Ctrl+T` / `F8` 手动切换，`NO_COLOR` 自动回退无色模式）。按 `Ctrl+O`（`F2`）在底部内联展开二维结果网格 / 执行计划 / 白盒算子剖析面板（网格内 `Enter` 查看 JSON/Variant 单元格详情），`Ctrl+B` 展开 Catalog & Schema 浏览器（`/` 过滤、`Enter` 预览、`i` 插入），`Ctrl+S` 无损导出完整结果（CSV、TSV、JSONL、JSON、Markdown），`F1` 查看快捷键（全程不进 Alternate Screen、不清空原有滚动历史，按 `Esc` 收回提示符），`Ctrl+Q` 退出。

全部点命令均可在提示符直接输入执行：

| 类别 | 常用点命令 | 行为说明 |
| --- | --- | --- |
| **Catalog 探索** | `.catalogs`（`\l`）/ `.use <catalog[.ns]>` / `.tables [pattern]`（`\dt`） | 列出已挂载的 `Catalog`、切换默认 Catalog/Namespace（亦支持 SQL `USE <catalog>[.<ns>]`）或按通配符筛选表 |
| **表结构与摘要** | `.schema [table]`（`\d`）/ `.describe <table>` / `.summarize <table>` | 查看表列定义或快速计算各列统计摘要 |
| **工作区与会话** | `.workspace [show\|init\|load <file>\|save [path]\|reset]` / `.settings [key]` | 查看脱敏工作区、加载或保存 `Goosefile`、检查会话参数（用 `set k = v;` 修改） |
| **连接与脚本** | `.connect <target> [--token ...]` / `.read <path>`（`\i`） | 在线切换 `:memory:`、本地 `.goose` 或远程 Coordinator；执行 SQL 文件 |
| **显示与重定向** | `.mode <fmt>` / `.maxrows <N\|off>` / `.output [path\|stdout]` / `.once <path>` | 切换输出格式、调整终端预览行数上限（默认 `40`）或将结果重定向到文件 |
| **计时与剖析** | `.timer [on\|off]` / `.explain [on\|off]` / `.perf [on\|off\|--export FILE]` | 打印耗时、展示执行计划或将算子剖析导出为离线 HTML 报告 |
| **退出** | `.quit`（`.exit`、`\q`） | 退出 REPL 会话 |

REPL 历史默认以 `0600` 权限保存在 `~/.goose_history`（可通过 `GOOSE_HISTORY` 覆盖，上限 `2,000` 条），并自动过滤前导空格行、`secret ...` 块、含查询参数或用户信息的 URI 以及包含 `TOKEN`、`SECRET_KEY`、`PASSWORD` 等凭证关键字的输入。

## 延伸阅读

- [CLI 完整参数参考 (EN)](../../reference/cli.md) — `goose sql`、`goose serve`、`goose worker` 等全部子命令的完整参数、环境变量与 `config.toml` 键名对照表。
- [查询剖析与执行流回放](./profiling.md) — 使用 `EXPLAIN ANALYZE`、`goose perf` 与执行流采样定位性能瓶颈。

## 检查数据和导出查询证据

```sh
goose inspect ./sales.parquet --sample 3
goose inspect lake.orders -w Goosefile.toml --format agent
goose sql --format agent --evidence-out ./run-01 -c "SELECT id FROM orders ORDER BY id"
```

`inspect` 支持 Parquet、CSV、JSON、JSONL、NDJSON、`.goose`、本地目录和工作区中的表或视图。检查会分批扫描完整数据，统计行数、空值比例和极值。`--sample` 只限制整个目标的预览行数，默认 5，设为 0 可省略样本。

批量查询使用 `--format agent` 时，每条查询输出一个紧凑 JSON 对象。按 `schema` 顺序读取 `rows` 中的值。预览最多返回 100 行，`row_count` 为完整行数，`returned_rows` 为预览行数，`truncated` 标记截断，`summary` 给出执行摘要。

`--evidence-out` 仅接受一条前台 SQL。指定已存在父目录下的新目录，客户端通过重命名一次性发布 `query.sql`、`metadata.json` 和包含全部结果的 `rows.jsonl`。导出会拒绝已存在的目标、父目录跳转、符号链接及识别到的凭据标记。请勿将机密数据选入结果集。

## 复用草稿和批量执行

```sh
goose sql --scratch-dir ./drafts --input sales=sales.csv --format agent \
  --param floor=10 -c 'SELECT id, amount FROM sales WHERE amount >= :floor'
# 将上一步的 summary.scratch_id 赋给 RESULT_ID 后继续查询
goose sql --scratch-dir ./drafts --input prior="$RESULT_ID" \
  -c 'SELECT sum(amount) AS total FROM prior'
goose sql --format agent --param n=10 -c 'SELECT :n AS n; SELECT $n + 1 AS next_n'
```

显式传入 `--scratch-dir` 时，客户端把每个前台查询的完整表格结果写到 `<查询 ID>.goose`，表名为 `result`。其他输出格式会在标准错误中显示文件名。仅设置环境变量或配置文件不会开启结果留存。请在已有父目录下选用私有目录，用完后自行清理。保存时会检查可识别的凭据标记，请勿传入或查询机密数据。

本地可重复使用 `--input` 绑定 CSV、JSON、JSONL、NDJSON、Parquet、单表 Goose 文件或显式草稿目录中的查询 ID。路径禁止父目录跳转和符号链接。连接协调器时，输入为远端作业 ID，不上传本地文件。

`--param` 为 `-c`、`-f` 或标准输入中的 `:name` 和 `$name` 绑定标量值。值按 JSON 标量解析，普通文本按字符串处理，可用 `--param 'code="001"'` 明确指定字符串。引号和注释内的文本保持原样。脚本先统一绑定再顺序执行，遇错停止，已完成的结果保留。使用 `--format agent` 时，每条查询单独输出一行含执行摘要的 JSON。
