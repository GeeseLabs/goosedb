---
title: CLI 与交互式 REPL
description: goose 命令行工具的子命令概览、管道与输出格式、goose.toml 配置分层及交互式终端 REPL 用法。
---

# CLI 与交互式 REPL

`goose` 单体可执行文件集成了本地进程内查询、交互式终端 REPL、零 SQL 数据检查/转换/对比、远程异步作业管理、离线 `Goosefile` 校验以及无状态集群节点启动能力。本地模式直接在当前进程内执行 SQL（`Ctrl-C` 立即取消）；传入 `-C`/`--connect` 或设置 `GOOSE_CONNECT` 时则通过 Arrow IPC 连接远程 Coordinator。

## 子命令与位置简写

直接运行 `goose` 可在交互终端中进入 SQL REPL（有管道输入时直接执行管道 SQL 或自动嗅探数据，非 TTY 且空输入时输出简洁用法并正常退出 `0`）；拼错子命令（如 `goose serv`）会直接给出拼写建议而不会误当作 SQL 执行；运行 `goose --help` 可查看全部子命令概览与示例，所有子命令均支持 `-h`/`--help` 与 `-V`/`--version`（`serve`/`worker`/`ui` 默认在 `-h` 折叠底层调优参数，在 `--help` 中完整展示）。

| 子命令 | 作用 |
| --- | --- |
| `goose sql` | 非交互式执行 SQL/管道、用 `--perf` / `--perf-out` 导出执行剖析，或打开本地/远程交互式 TUI REPL |
| `goose inspect` | 分析文件、目录、URI 或工作区表的 Schema、行数、基数、Top 值与数值分位数 |
| `goose diff` | 对比两份数据的 Schema、行数、列摘要与按主键/多重集行级差异（退出码 `0`/`1`/`2`） |
| `goose copy` | 在 CSV、TSV、JSON（本地/标准输出数组）、JSONL、Parquet（`.parquet`/`.pq`）、`.goose`、`stdin`/`stdout`（`-`）与本地/远端表之间复制或转换（支持 `--where`、`--limit`、`--show-sql`、`-C`/`--connect`） |
| `goose completions` | 生成 `bash`、`zsh`、`fish`、`powershell` 补全脚本 |
| `goose mcp` | 通过 stdio 暴露受限的 MCP (`2025-03-26`) 目录、执行计划与 SQL 工具 |
| `goose ui` | 启动本地回环 Web Console（`127.0.0.1`，支持 `--watch` 热重载 `Goosefile`） |
| `goose serve` | 启动无状态 HTTP Coordinator，暴露 `/api/v1/*`、`/metrics` 与离线 Web Console（`--open` 自动打开浏览器） |
| `goose worker` | 作为无状态 Worker 加入集群（`--join`）或运维管理 Worker（`list`、`drain`、`undrain`） |
| `goose job` | 管理远程后台作业（`ls`、`show`、`wait`、`cancel`、`result --limit/--offset/-o`） |
| `goose flock` | 管理本地共享 Flock 集群（`profiles`、`up`、`ls`、`status`、`down`） |
| `goose workspace` | 管理 `Goosefile`：`init`、`check`（含 `--show` 与 `--schema`）、`diff` 与 `reload` |

当第一个参数不是子命令时，`goose` 会自动补入 `sql` 子命令并识别本地单表数据文件（自动绑定为 `_`）、目录 Catalog（传入不存在的新目录加 SQL 时自动建库；传入不存在的 `.goose` 路径会提示仓库必须是目录而非单表文件）、`sample://` 或远端对象存储 URI 简写。触发 `--grant` 或 `Goosefile.toml` 沙箱越界拒绝时，CLI 会直接附带一行可复制修复命令：

```sh
goose "CALL sample_query('tpch', 6)"                                                  # 进程内执行单条 SQL
goose ./warehouse "CREATE TABLE t AS SELECT 1 AS id"                                  # 首次运行自动创建本地目录仓库
goose ./events.goose "SELECT COUNT(*) FROM _"                                         # 直接查询本地单表数据文件
goose copy ./orders.parquet ./orders.jsonl --where "o_orderstatus = 'F'" --limit 100 --overwrite
goose -C http://127.0.0.1:8080 --token "$TOKEN" "CALL sample_query('tpch', 6)"        # 提交至远程 Coordinator
goose workspace check                                                                 # CI 离线校验 Goosefile
```

### 远程后台作业（`--detach` 与 `goose job`）

连接远程 Coordinator 时，`goose sql --detach` 会在服务端接收语句后立即向 `stdout` 输出作业引用并退出，随后可在任意终端通过 `goose job` 追踪状态或拉取结果：

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080
export GOOSE_TOKEN=goose-dev-token

job_id=$(goose sql --detach "CALL sample_query('tpch', 6)")
goose job wait "$job_id"
goose job result "$job_id" --limit 20 --offset 0
goose job result "$job_id" -o result.jsonl
```

通过命名连接或 Flock 提交时，`--detach` 输出 `<connection>:<job_id>`，后续命令无需再传连接参数。`@last` 指最近一次提交，`--tag` 为提交命名。可用 `--input prior=@daily` 在 Coordinator 上二次查询保留结果，或用 `job('<ref>')` 自动缓存并在本地与外部数据关联：

```sh
goose sql -C flock://analytics --detach --tag daily "SELECT region, sum(amount) AS total FROM sales GROUP BY 1"
goose job wait @daily
goose -C flock://analytics --input prior=@daily "SELECT count(*) FROM prior"
# 先清除 GOOSE_CONNECT，使本地 `job('@daily')` 与本地工作区中的 targets 表关联执行
unset GOOSE_CONNECT
goose sql -w ./Goosefile.toml -c "SELECT * FROM job('@daily') JOIN targets USING (region)"
```

### 非交互式 SQL 的耗时摘要

若未显式配置代理模式，非交互式 SQL 会检测 `CODEX_CI` 等环境变量。非空且值不是 `0`、`false`、`off` 或 `no`（忽略大小写）时会启用代理模式，可能在标准错误流输出 `[goose] elapsed=…` 摘要。`--no-timing` 只控制常规计时。脚本可用 `goose sql --no-agent --format jsonl -c 'SELECT 1 AS n' > rows.jsonl` 关闭代理模式，只保存标准输出，并保留错误提示。

## 管道输入、输出格式与退出码

`--format` 仅包含 6 种正交数据格式：`table`（默认；交互终端自动渲染带列类型与执行位置 `· local` / `· flock <name> (coordinator|N workers)` 页脚的 Unicode 表格，管道输出或传入 `--ascii` 时渲染 ASCII 表格）、`markdown`（别名 `md`）、`csv`、`tsv`、`json` 与 `jsonl`（别名 `ndjson`）。垂直键值卡片通过独立开关 `-x` / `--expanded` 控制，`--agent` 作为行为开关（省略 `--format` 时默认输出紧凑 Markdown 表格，在 `stderr` 输出含 `placement=...` 的成本摘要，并可与 `--agent --format jsonl` 自由组合）：

```sh
# 从 stdin 流式读取 CSV（最多缓冲 64 MiB，自动识别 .gz/.zst）并输出 JSON Lines
printf 'id,amount\n1,125\n2,340\n' | goose sql -c "SELECT * FROM read_csv('-')" --format jsonl

# 从标准输入读取多语句 SQL 脚本并以 RFC 4180 CSV 导出
goose sql -f - --format csv < report.sql > report.csv
```

- **退出码**：`0` 表示成功（或下游管道如 `| head` 提前关闭）；`1` 表示 SQL、认证、配置或网络错误；`2` 表示命令行参数错误；`130` 表示非交互式执行收到 `SIGINT`（`Ctrl-C`）。
- **源码级错误定位**：当 SQL 存在语法或类型绑定冲突时，CLI 会在 `stderr` 打印原始行号与宽字符对齐的下划线标注（涉及凭证字面量时仅报告位置，不回显 SQL 原文）。

## 配置优先级与 `--cache-dir` 默认 `sql` 作用域

本地 `goose sql` 默认自动发现当前目录下的 `./Goosefile` 或 `./Goosefile.toml`（`--no-workspace` 可禁用自动发现；远程 SQL 与 `goose serve` 绝不隐式加载 `./Goosefile`，须显式传入 `-w Goosefile.toml`）。

配置文件采用 4 层清晰优先级（后者覆盖前者）：内置默认值 → 用户级 `~/.config/goose/goose.toml` → 显式 `--config FILE` → `GOOSE_*` 环境变量与命令行参数（`goose.toml` 统一收拢为 `[client]`、`[connection.<name>]`、`[execution]`、`[server]`、`[auth]` 5 个正交分段）。你可在用户配置文件中声明命名连接并通过 `goose sql -C prod` 切换，或在 REPL 中使用 `.set` / `.config export` 查看与导出脱敏配置：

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
| **连接与脚本** | `.connect <target> [--token ...]` / `.read <path>`（`\i`） | 在线切换 `:memory:`、本地目录 Catalog 或远程 Coordinator / Flock；执行 SQL 文件 |
| **显示与重定向** | `.mode <fmt>` / `.maxrows <N\|off>` / `.output [path\|stdout]` / `.once <path>` | 切换输出格式、调整终端预览行数上限（默认 `40`）或将结果重定向到文件 |
| **计时与剖析** | `.timer [on\|off]` / `.explain [on\|off]` / `.perf [on\|off\|export [--no-sql] FILE]` | 打印耗时、展示执行计划或将算子剖析导出为离线 `.html`/`.gprof.jsonl`/`.svg`/`.json` 报告（`--no-sql` 脱敏） |
| **退出** | `.quit`（`.exit`、`\q`） | 退出 REPL 会话 |

REPL 历史默认以 `0600` 权限保存在 `~/.goose_history`（可通过 `GOOSE_HISTORY` 覆盖，上限 `2,000` 条），并自动过滤前导空格行、`secret ...` 块、含查询参数或用户信息的 URI 以及包含 `TOKEN`、`SECRET_KEY`、`PASSWORD` 等凭证关键字的输入。

## 延伸阅读

- [CLI 完整参数参考 (EN)](../../reference/cli.md) — `goose sql`、`goose serve`、`goose worker` 等全部子命令的完整参数、环境变量与 `goose.toml` 键名对照表。
- [查询剖析与执行流回放](./profiling.md) — 使用 `EXPLAIN ANALYZE`、`--perf` / `--perf-out` 与执行流采样定位性能瓶颈。

## 检查数据与结构化代理输出

```sh
goose inspect ./sales.parquet --sample 3
goose inspect lake.orders -w Goosefile.toml --agent
```

`inspect` 支持 Parquet（`.parquet`/`.pq`）、CSV、TSV、JSON、JSONL、NDJSON、`.goose`、本地目录、远程 URI 和工作区中的表或视图。默认每张表最多扫描 `100,000` 行来统计行数、空值比例和极值（超出时返回 `stats_truncated: true`）；如需计算全量完整统计，请显式传入 `--max-scan-rows 0`。`--sample` 只限制整个目标的预览行数，默认 5，设为 0 可省略样本。

传入 `--agent`（或在编码代理环境下自动启用）时：`goose sql` 在省略 `--format` 时默认输出带列类型的紧凑 Markdown 表格（默认 50 行上限并附截断说明），并在 `stderr` 输出 `[goose] elapsed=…` 耗时与扫描字节摘要；亦可与 `--format json` 或 `--format jsonl` 自由组合。`goose inspect --agent` 与 `goose diff --agent` 则输出有界截断的 JSON 报告。

## 复用草稿和批量执行

```sh
goose sql --scratch-dir ./drafts --input sales=sales.csv --format json \
  --param floor=10 -c 'SELECT id, amount FROM sales WHERE amount >= $floor'
# 将上一步的 scratch_id 赋给 RESULT_ID 后继续查询
goose sql --scratch-dir ./drafts --input prior="$RESULT_ID" \
  -c 'SELECT sum(amount) AS total FROM prior'
goose sql --format json --param n=10 -c 'SELECT $n AS n; SELECT $n + 1 AS next_n'
```

显式传入 `--scratch-dir` 时，客户端把每个前台查询的完整表格结果写到单表列存文件 `<查询 ID>.goose`。其他输出格式会在标准错误中显示文件名。仅设置环境变量或配置文件不会开启结果留存。请在已有父目录下选用私有目录，用完后自行清理。保存时会检查可识别的凭据标记，请勿传入或查询机密数据。

本地可重复使用 `--input` 绑定 CSV、JSON、JSONL、NDJSON、Parquet、单表 Goose 文件或显式草稿目录中的查询 ID，路径禁止父目录跳转和符号链接。连接协调器（`-C`/`--connect`）时，`--input` 既支持保留的远端作业 ID/引用，也支持本地文件（自动通过 `POST /api/v1/uploads` 附带 `X-Content-SHA256` 校验上传，并在作业终态后释放）。

`--param` 为 `-c`、`-f` 或标准输入中的 `$name` 绑定标量值。值按 JSON 标量解析，普通文本按字符串处理，可用 `--param 'code="001"'` 明确指定字符串。引号和注释内的文本保持原样。脚本先统一绑定再顺序执行，遇错停止，已完成的结果保留。使用 `--format json` 时，每条查询单独输出一行包含 `rows`、`columns`、`wall_ms` 与可选 `scratch_id` 的 JSON 对象。
