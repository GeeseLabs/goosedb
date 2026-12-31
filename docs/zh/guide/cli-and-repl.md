---
title: CLI 与交互式 REPL
description: goose 命令行工具的纯 Unix SQL 过滤器、非 TTY 纯净 TSV 管道、-o 直接导出、内联 TUI REPL、远端 Flock 运维及 goose.toml 配置分层用法。
---

# CLI 与交互式 REPL

`goose` 单体可执行文件本身即是本地/远端 Unix SQL 过滤器与交互式内联 REPL，同时集成离线 `Goosefile` 校验、本地 Web Console、远端异步作业管理、远端 Flock 集群运维以及无状态集群节点启动能力。本地模式直接在当前进程内执行 SQL（`Ctrl-C` 立即取消）；传入 `-C`/`--connect` 或设置 `GOOSE_CONNECT` 时则通过 Arrow IPC 连接远端 Coordinator。

## 根命令 SQL 入口与子命令

根命令 `goose [OPTIONS] [-c <SQL> | -f <FILE.sql>]` 是唯一 SQL 入口（不带子命令）：

- 交互终端直接运行 `goose` 进入内联 TUI REPL；管道或重定向 `stdin` 直接执行其中的 SQL（非 TTY 空输入时输出简洁用法并正常退出 `0`）。
- 搭配 `-c <SQL>` 或 `-f <FILE.sql>` 且 `stdin` 非 TTY 时，自动嗅探管道输入中的 CSV、TSV、JSON、JSONL、Parquet 或 `.goose` 并绑定为 `_`（及 `stdin`）。
- 使用 `-o, --output <PATH>` 按文件扩展名（`.parquet`、`.goose`、`.csv`、`.tsv`、`.json`、`.jsonl`/`.ndjson`、`.md`）直接原子写出，`stdout` 保持零污染。
- 误传裸位置参数（如 `goose "SELECT 1"` 或 `goose ./orders.parquet`）会确定性给出一行 `goose -c "..."` 提示；拼错子命令（如 `goose serv`）会给出拼写建议。

| 子命令 | 作用 |
| --- | --- |
| `goose`（根命令） | 执行 `-c`/`-f`/管道 SQL、自动嗅探 `stdin` 为 `_`、`-o` 按后缀写出、`--perf`/`--perf-out` 剖析，或打开内联 TUI REPL |
| `goose completions` | 生成 `bash`、`zsh`、`fish`、`powershell` 补全脚本 |
| `goose mcp` | 通过 stdio 暴露受限的 MCP (`2025-03-26`) 目录、执行计划与 SQL 工具 |
| `goose ui [PATH]` | 启动本地回环 Web Console（`127.0.0.1`），默认分配退出即清临时 spill 目录，传入 `[PATH]` 时自动聚焦并预填 `SELECT * FROM ... LIMIT 100;` |
| `goose serve` | 启动无状态 HTTP Coordinator，暴露 `/api/v1/*`、可选 `--pg-port`、`/metrics` 与离线 Web Console（`-d`/`--catalog`、`-w`/`--workspace`、`--open`） |
| `goose worker` | 作为无状态 Worker 守护进程加入集群（`--join <URL>`） |
| `goose flock` | 运维远端分布式 Flock 集群（`status`、`workers`、`drain <ID>`、`undrain <ID>`、`reload`） |
| `goose job` | 管理远端后台作业（`ls`、`show`、`wait`、`cancel`、`result --limit/--offset/-o`） |
| `goose workspace` | 管理本地 `Goosefile.toml`：`init`（默认挂载 `"."`）与 `check`（含 `--show`、`--schema`、`--online` 及本地挂载路径存在性校验） |

```sh
goose -c "CALL sample_query('tpch', 6)"                                                  # 进程内执行单条 SQL
goose -d ./warehouse -c "CREATE TABLE t AS SELECT 1 AS id"                               # 首次运行自动创建本地目录仓库
goose -c "SELECT * FROM sample.tpch.orders" -o ./orders.parquet                          # 按扩展名直接写出 Parquet
goose -c "SUMMARIZE './orders.parquet'"                                                  # 用 SQL 查看 Schema 与分布摘要
printf 'id,amount\n1,125\n2,340\n' | goose -c "SELECT id, amount FROM _ WHERE amount > 200"
goose -C http://127.0.0.1:8080 --token "$TOKEN" -c "CALL sample_query('tpch', 6)"        # 提交至远端 Coordinator
goose workspace check                                                                    # CI 离线校验 Goosefile
```

触发 `--grant` 或 `Goosefile.toml` 沙箱越界拒绝时，CLI 会直接附带一行可复制修复命令（`goose serve --grant ...`、`Goosefile.toml` 或 `--input`）。

### 远端 Flock 运维与后台作业（`goose flock`、`--detach`、`goose job`）

使用 `goose flock` 运维远端 Coordinator 及其 Worker 池：

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080
export GOOSE_TOKEN=goose-dev-token

goose flock status
goose flock workers
goose flock drain worker-1 --wait --timeout 60s
goose flock undrain worker-1
goose flock reload
```

连接远端 Coordinator 时，`goose --detach -c "..."` 会在服务端接收语句后立即向 `stdout` 输出作业引用并退出，随后可在任意终端通过 `goose job` 追踪状态或拉取结果：

```sh
job_id=$(goose --detach -c "CALL sample_query('tpch', 6)")
goose job wait "$job_id"
goose job result "$job_id" --limit 20 --offset 0
goose job result "$job_id" -o result.jsonl
```

通过 `goose.toml` 中声明的命名连接 `[connection.<name>]` 提交时，`--detach` 输出 `<connection>:<job_id>`，后续命令无需再传连接参数。`@last` 指最近一次提交，`--tag` 为提交命名。可用 `--input prior=@daily` 在 Coordinator 上二次查询保留结果，或用 `job('<ref>')` 自动缓存并在本地与外部数据关联：

```sh
goose -C prod --detach --tag daily -c "SELECT region, sum(amount) AS total FROM sales GROUP BY 1"
goose job wait @daily
goose -C prod --input prior=@daily -c "SELECT count(*) FROM prior"
# 先清除 GOOSE_CONNECT，使本地 `job('@daily')` 与本地工作区中的 targets 表关联执行
unset GOOSE_CONNECT
goose -w ./Goosefile.toml -c "SELECT * FROM job('@daily') JOIN targets USING (region)"
```

## Unix 纯净管道 TSV、输出格式与退出码

输出协议严格遵循 Unix TTY 规则，绝不因宿主终端环境变量篡改 `stdout` 格式：

- **交互终端（TTY）默认 `table`**：输出带列类型副标题与执行位置页脚（`· local`、`· flock <name> (coordinator)` 或 `· flock <name> (N workers)`）的 Unicode 表格；可用 `--ascii` 切 ASCII 边框或 `-x`/`--expanded` 切垂直键值卡片。
- **管道/重定向（非 TTY）默认纯净 `TSV`**：未显式指定 `--format`、`GOOSE_FORMAT`、`[client].format` 或 `-x` 时，默认输出**无表头、无边框、无页脚**的纯净 TSV，使 `n=$(goose -c "SELECT COUNT(*) ...")`、`| wc -l`、`| awk`、`| cut`、`| sort`、`| diff` 开箱即用；传入 `--header` 可显式加表头。
- **显式 `--format`**：支持 `table`、`markdown`（别名 `md`）、`csv`、`tsv`、`json` 与 `jsonl`（别名 `ndjson`）。显式 `--format csv`/`tsv` 默认带表头，可用 `--no-header` 关闭。

```sh
# 从 stdin 自动嗅探 CSV 并在管道中输出纯净无表头 TSV
printf 'id,amount\n1,125\n2,340\n' | goose -c "SELECT id, amount FROM _ WHERE amount > 200"

# 从标准输入读取多语句 SQL 脚本并以 RFC 4180 CSV 导出
goose -f - --format csv < report.sql > report.csv
```

- **退出码**：`0` 表示成功（或下游管道如 `| head` 提前关闭）；`1` 表示 SQL、认证、配置或网络错误；`2` 表示命令行参数错误；`130` 表示非交互式执行收到 `SIGINT`（`Ctrl-C`）。
- **源码级错误定位**：当 SQL 存在语法或类型绑定冲突时，CLI 会在 `stderr` 打印原始行号与宽字符对齐的下划线标注（涉及凭证字面量时仅报告位置，不回显 SQL 原文）。

## 配置优先级与 `--cache-dir` 默认 `sql` 作用域

本地 `goose` 默认自动发现当前目录下的 `./Goosefile` 或 `./Goosefile.toml`（`--no-workspace` 可禁用自动发现；远端查询与 `goose serve` 绝不隐式加载 `./Goosefile`，须显式传入 `-w Goosefile.toml`）。

配置文件采用 4 层优先级（后者覆盖前者）：内置默认值 → 用户级 `~/.config/goose/goose.toml` → 显式 `--config FILE` → `GOOSE_*` 环境变量与命令行参数（`goose.toml` 统一收拢为 `[client]`、`[connection.<name>]`、`[execution]`、`[server]`、`[auth]` 5 个正交分段）。连接上下文遵循 `~/.ssh/config` 无全局可变状态模型，在 `goose.toml` 声明 `[connection.<name>]`，按命令用 `-C`/`--connect` 或按 Shell 会话用 `GOOSE_CONNECT` 选择：

```toml
[execution]
threads = 4

[connection.prod]
endpoint = "https://goosedb.example.com"
token_file = "prod.token"
```

默认情况下，根命令 `goose` 不向本地磁盘写入任何缓存或落盘文件。启用 `--cache-dir <DIR>`（或通过 `--scratch-dir <DIR>` 自动派生 `<DIR>/cache`）后，默认使用 **`sql` 作用域**，将元数据缓存与列块缓存隔离存放在 `<DIR>/sql/` 子目录下，避免与同机运行的 Worker 或嵌入式实例互相驱逐缓存。内存配额与双层缓存细节详见 [缓存、内存预算与外部落盘](./caching-and-spill.md)。

## 交互式内联 TUI REPL

在交互式终端直接运行 `goose` 即可进入 **Inline（非全屏）** TUI REPL；当 `stdin` 为管道或脚本重定向时，CLI 按纯文本非交互式执行。

- **终端原生滚动流与零鼠标劫持**：运行在 `Viewport::Inline` 底座上，不进入 Alternate Screen、绝不启用鼠标捕获，终端自带滚轮翻页和鼠标拖选复制始终自然可用，退出后输出依然保留在终端历史中。无边框轻盈提示符（`local ❯ ` / `flock:<name> ❯ `）配单行极简状态提示，运行中自擦除刷新单行实时进度（`Ctrl+C` 立即取消而不退出）。
- **SQL 优先提示符、外部编辑器与本地文件列补全**：完整 SQL（`;` / `\G` 结尾，或单行 `SHOW`、`DESCRIBE`/`DESC`、`SUMMARIZE`、`USE`、`SET`、`RESET` 免分号回车即跑）按 `Enter` 直接提交，未写完自动续行（`Shift+Enter` / `Alt+Enter` 强制换行）。按 `Ctrl+X Ctrl+E` 调用 `$VISUAL`/`$EDITOR` 编辑当前 SQL 缓冲。输入 `.`、`表名.` 或按 `Tab` 补全 Catalog、Schema、表、列、本地文件以及本地数据文件列名（`.parquet`、`.goose`、`.csv`、`.tsv`、`.jsonl`/`.ndjson`、`.json`）；行尾展示历史灰色提示（`Right` / `End` 采纳），`Up` / `Down` 翻历史，`Ctrl+R` 模糊搜索 `~/.goose_history`（`0600` 权限）。
- **按需只读查看器（`Ctrl+O`）与明暗主题自适应**：启动自动检测终端明暗（**Paper Light** / **Studio Dark**，`Ctrl+T` / `F8` 切换，`NO_COLOR` 无色模式）。宽表自动折叠并给出 `^O inspect` 提示；按 `Ctrl+O`（`F2`）进入只读二维结果、执行计划与算子剖析查看器（`1`–`3` 切页签，`Enter` 展开单元格，`q` / `Esc` 秒退）。完整可视化目录树浏览交由 `goose ui [PATH]`。

点命令精简为 10 个 SQL 无法替代的纯客户端控制命令（敲入 `.tables`、`.summarize`、`.settings`、`.perf` 等已删点命令会直接输出一行对应 SQL 或 CLI 参数提示）：

| 点命令 | 别名 | 作用 |
| --- | --- | --- |
| `.help [cmd]` | `help`、`\h`、`\?` | 显示客户端点命令与内置样例查询 |
| `.mode <fmt>` | `.format` | 切换输出格式（`table`、`markdown`、`csv`、`tsv`、`json`、`jsonl`） |
| `.expanded [off\|on\|auto]` | `\x` | 切换垂直键值卡片展示（单条语句亦可以 `\G` 结尾） |
| `.output [path\|stdout]` | — | 将后续查询结果持续重定向到文件或恢复 `stdout` |
| `.once <path>` | — | 仅将下一条查询结果写入文件 |
| `.read <path>` | `\i` | 执行本地 SQL 脚本文件 |
| `.connect [target\|local]` | `\c` | 切换本地 `:memory:` / 目录 Catalog、远端 Coordinator URL 或 `[connection.<name>]` |
| `.cd [path]` | — | 切换 REPL 当前工作目录 |
| `.clear` | `clear` | 清空终端屏幕 |
| `.quit` | `.exit`、`.q`、`exit`、`quit`、`\q` | 退出 REPL |

REPL 历史默认以 `0600` 权限保存在 `~/.goose_history`（可通过 `GOOSE_HISTORY` 覆盖，上限 `2,000` 条），自动过滤前导空格行、`secret ...` 块、含查询参数或用户信息的 URI 以及凭证关键字。

## 复用草稿与参数化批量执行

```sh
goose --scratch-dir ./drafts --input sales=sales.csv --format json \
  --param floor=10 -c 'SELECT id, amount FROM sales WHERE amount >= $floor'
# 将上一步返回的 scratch_id 赋给 RESULT_ID 后继续二次查询
goose --scratch-dir ./drafts --input prior="$RESULT_ID" \
  -c 'SELECT sum(amount) AS total FROM prior'
goose --format json --param n=10 -c 'SELECT $n AS n; SELECT $n + 1 AS next_n'
```

显式传入 `--scratch-dir` 时，客户端将每个前台查询结果存为单表列存文件 `<查询 ID>.goose`（仅设置环境变量或配置文件不会开启结果留存）。本地可重复使用 `--input` 绑定 CSV、TSV、JSON、JSONL、NDJSON、Parquet、`.goose` 或显式草稿目录中的查询 ID；连接远端 Coordinator（`-C`/`--connect`）时，`--input` 同时支持远端作业引用与本地文件（自动经 `POST /api/v1/uploads` 附 `X-Content-SHA256` 上传，作业终态后释放）。

`--param` 为 `-c`、`-f` 或标准输入中的 `$name` 绑定标量值（按 JSON 标量解析，普通文本按字符串处理，引号和注释内原样保留）。

## 延伸阅读

- [CLI 完整参数参考 (EN)](../../reference/cli.md) — 根命令、`goose ui`、`goose serve`、`goose worker`、`goose flock` 等全部参数、环境变量与 `goose.toml` 键名对照表。
- [查询剖析与执行流回放](./profiling.md) — 使用 `EXPLAIN ANALYZE`、`--perf` / `--perf-out` 与执行流采样定位性能瓶颈。
