# Goosefile 工作区

本地 SQL 会自动发现当前目录中唯一的 TOML 格式 Goosefile：`Goosefile.toml` 或无扩展名的 `Goosefile`。用 `-w FILE` 指定 `.toml` 文件或无扩展名 `Goosefile`，用 `--no-workspace` 禁用自动发现。远程连接和服务端需要显式配置。HTTP 接口（`/api/v1/query`、`/api/v1/jobs`）与嵌入式 FFI/SDK 同时接受每请求无状态的内存 JSON 工作区对象（`{...}`）。

版本号可省略。显式指定时只接受整数 1。以 .goose 结尾的 URI 推断为列存工作集文件（单个本地文件，默认只读，不提供多进程并发写事务），本地目录推断为 directory。其他类型请写明 type。目录和数据库默认只读。

```toml
[auth.s3_lake]
type = "aws_chain"
scope = "s3://my-bucket/"
region = "us-east-1"

[defaults]
catalog = "lake"
read_only = false

[catalogs.raw]
uri = "./events"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
read_only = false

[limits]
timeout = "30s"
max_scan = "2 GiB"

[tables.events]
uri = "./events.csv"
format = "csv"

[views.recent]
sql = '''
SELECT *
FROM events
LIMIT 10
'''

[profiles.prod.limits]
timeout = "2m"
max_scan = "10 GiB"

[profiles.prod.catalogs.lake]
type = "iceberg"
uri = "s3://my-bucket/warehouse"
auth = "s3_lake"
read_only = false
```

`[defaults]` 仅声明 `catalog` 与 `read_only`；`[limits]` 仅声明 `timeout` 与 `max_scan`。引擎运行时与服务端参数（如 `stage_execution_mode`、`max_recursion_depth`、`max_inflight_reads` 以及 Notebook 单元格输入限额）归属服务端/CLI 配置、作业请求或 SQL `SET`，不再放入 `Goosefile.toml`。

在文件开头使用 `include = ["base.toml"]`。加载器按顺序合并被引用的文件，再应用本文件和所选配置。相对路径以声明它的文件所在目录为基准。重复资源名会导致错误。视图只接受只读查询。

```sh
goose workspace init
goose workspace check
goose workspace plan --profile prod --format json
goose workspace diff base.toml candidate.toml
goose workspace schema
```

生成模板不会覆盖现有文件。默认检查和预览不会读取凭据。在受信任的工作区中通过 `[auth.*]` 引用 IAM Role（`aws_chain`）、环境变量或凭据文件；在服务端 `Goosefile` 中可在 `[auth.*]`（含 `aws_chain`）上设置 `internal = true`，将运维级凭据限定为仅对服务端声明的目录与托管 Shuffle 可见。远端作业只接受已解析的工作区，不能引用主机文件、环境变量或本地目录。

## 在同一会话使用本地与远程目录

在远端目录中直接声明 Coordinator 的 `endpoint`，并通过可选 `auth` 引用 `[auth.*]` 中的 `bearer` 或 `oauth2` 凭据（无需依赖本机 `config.toml`）。远端目录需要显式指定工作区文件（`-w FILE`）。

```toml
[auth.sg_token]
type = "bearer"
token.env = "GOOSE_SG_TOKEN"

[catalogs.prod]
type = "remote"
endpoint = "https://goose-sg.example.com"
auth = "sg_token"
```

远端目录默认只读。在 `[catalogs.prod]` 下设 `read_only = false` 可转发写语句。每个源和目标都必须使用同一个远端 `endpoint` 与认证配置并显式允许写入；会话、工作区和 Coordinator 仍可拒绝。混用本地与远端数据的语句（包括 `COPY` 在文件与远端表之间）会被拒绝。

## 把保留的作业结果作为表

本地表的 URI 写成 `job:<ref>` 时，从客户端缓存读取远程作业结果。引用可以是作业 ID、`<connection>:<job_id>`、`@last` 或 `@<tag>`，与 `goose sql --detach` 的输出一致。缓存未命中时通过该作业的连接下载一次，之后的会话直接读取缓存文件，不再访问 Coordinator。

```toml
[tables.summary]
uri = "job:@nightly"
```

## 检查字段来源和读取权限

目录、表、视图都支持可选的 `description`，可记录业务口径或注意事项。没有文件后缀或以斜杠结尾的本地路径推断为目录。带后缀的目录请写成 `archive.2026/` 或显式指定类型，单个数据文件请放在 `tables` 下。

使用 `plan --format json` 查看合并后的工作区和字段来源 `sources`。键使用 JSON Pointer，例如 `/catalogs/raw/uri`。来源标注文件、选中的配置、推断或默认值。凭据保留环境变量名或文件路径，明文值脱敏。

`goose workspace check Goosefile.toml --online` 实际解析凭据、打开表、绑定视图并列出目录内容。检查远程计算时需显式指定文件，以核验已配置连接的作业列表读取权限。检查不会写入数据，也不能证明有写权限。

## 保存会话

在本地 REPL 中输入以下命令。

```text
ATTACH './events' AS raw;
USE raw;
CREATE VIEW recent AS SELECT * FROM raw.events LIMIT 10;
.workspace save snapshot.toml
```

省略路径时保存到 `Goosefile.toml`（多行 `views.*.sql` 会优先以 TOML 多行字面量字符串 `'''...'''` 输出）。命令行可用 `goose workspace save snapshot.toml -w base.toml --profile prod -c "USE raw"` 导出选定配置，可重复使用 `-c` 添加会话声明。导出不会执行查询、复制数据或保存临时表。已存在的目标文件或明文凭据会导致导出失败。请使用环境变量或文件引用。
