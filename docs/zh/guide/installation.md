---
title: 安装与构建
description: GooseDB 安装与源码构建指南，涵盖 pygoose Python 包、goose CLI、C11 动态/静态库、Docker Compose 集群与远程客户端。
---

# 安装与构建

安装 `pygoose` 后就能在 Python 进程内查询文件或连接远端服务。要启动 Coordinator 或从终端执行 SQL，请单独安装 `goose` 命令行工具或使用 Docker Compose。

`v1.0` 候选发布期间（`v1.0.0-rc1`），请在 `pip` 和 `install.sh` 中加上 `--pre`（或指定 `GOOSE_VERSION=v1.0.0-rc1`）。如需从本地源码一并构建命令行与 Python 绑定，可参阅[从本地到集群](./local-to-cluster.md)。

| 目标组件 | 获取方式 | 环境要求 |
| --- | --- | --- |
| **Python（`pygoose`）** | `pip install --pre pygoose`（PyPI 预编译 Wheel） | `Python 3.10+`，零第三方 Python 依赖；Linux `x86_64`/`aarch64`（`glibc >= 2.28`）、macOS `14+` `arm64`、Windows `x86_64`（`win_amd64`） |
| **`goose` CLI** | 一键安装脚本（`--pre`）、[GitHub Releases](https://github.com/GeeseLabs/GooseDB/releases) 预编译包或源码 `cargo build --locked --release -p goose-cli` | Linux `x86_64`/`aarch64`（`glibc >= 2.28` 或静态 `musl`）、macOS `14+` `arm64`、Windows `x86_64`（`msvc`）；源码构建需 `Rust 1.98.0+` |
| **C11 库与头文件（`goose.h`）** | GitHub Releases C SDK 预编译包、源码 `cargo build --locked --release -p goose-dataframe` 或 Docker `cabi` 目标 | Linux `glibc`、macOS `arm64`、Windows `x86_64`（`msvc`）；源码构建需 `Rust 1.98.0+` 或 Docker |
| **容器镜像与本地集群** | `ghcr.io/geeselabs/goosedb:<tag>` 多架构镜像或 `docker compose -f deploy/compose.yaml -f deploy/compose.local.yaml up --build` | Docker 与 Docker Compose（`linux/amd64`, `linux/arm64`） |
| **TypeScript 与 Go 远程客户端** | 从源码仓库 `sdks/typescript` 与 `sdks/go` 引用 | `Node.js 24+` 或 `Go 1.22+` |

## Python 包（`pygoose`）

`pygoose` 已发布至 PyPI，要求 `Python 3.10+` 且无任何第三方运行时依赖（`dependencies = []`）。官方预编译 Wheel 已打包 `libgoose_dataframe` 原生引擎，覆盖以下平台：

- **Linux `x86_64` 与 `aarch64`**：基于 `manylinux_2_28`，要求系统 `glibc >= 2.28`。
- **macOS Apple Silicon（`arm64`）**：支持 macOS 14.0 及以上版本。
- **Windows x64（`win_amd64`）**：预编译原生动态库内置于 Wheel 中。

使用 `pip` 或 `uv` 安装并验证内置引擎版本（`v1.0` 候选发布期间加 `--pre` / `--prerelease=allow`）：

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install --pre pygoose
python3 - <<'PY'
import pygoose
print(pygoose.version())
pygoose.sql("CALL sample_query('tpch', 6)").show()
PY
```

在尚无预编译 Wheel 的平台上，如果仅连接远程 HTTP Coordinator 集群，可以设置 `GOOSE_NO_BUNDLE_LIB=1` 安装纯标准库远程客户端；如需进程内嵌入，可先按下一节编译 `goose-dataframe` 再执行 `pip install -e ./python`。详见 [Python 嵌入（`pygoose`）](./embed/python.md)。

## `goose` CLI 与 C11 库（预编译包或源码编译）

每个带标签的版本都会在 [GitHub Releases](https://github.com/GeeseLabs/GooseDB/releases) 发布预编译压缩包与 `SHA256SUMS`：

- CLI 二进制包：
  - Linux `glibc >= 2.28`：`goose-<tag>-{x86_64,aarch64}-unknown-linux-gnu.tar.gz`
  - Linux 静态 `musl`（零动态库依赖，适配 Alpine / 极简容器 / 旧版 Linux）：`goose-<tag>-{x86_64,aarch64}-unknown-linux-musl.tar.gz`
  - macOS 14+ Apple Silicon：`goose-<tag>-aarch64-apple-darwin.tar.gz`
  - Windows x64（`msvc`）：`goose-<tag>-x86_64-pc-windows-msvc.zip`
- C11 SDK 包：
  - Linux `glibc` 与 macOS `arm64`：`libgoose_dataframe-<tag>-<target>.tar.gz`（含 `lib/libgoose_dataframe.{so,dylib}`、`lib/libgoose_dataframe.a` 与 `include/goose.h`）
  - Windows x64（`msvc`）：`libgoose_dataframe-<tag>-x86_64-pc-windows-msvc.zip`（含 `goose_dataframe.dll`、导入/静态库与 `include/goose.h`）

在 Linux 和 macOS 上可直接运行安装脚本（自动识别 Alpine `musl`，也可通过 `GOOSE_LIBC=musl` 强制拉取静态版；候选版本加 `--pre` 或指定 `GOOSE_VERSION=v1.0.0-rc1`）：

```sh
curl -fsSL https://goosedb.org/install.sh | sh -s -- --pre
```

如需从源码编译，GooseDB 工作区要求 **`Rust 1.98.0+`**（Rust 2024 Edition）。编译生成的 `goose` 可执行文件没有外部运行时依赖。

克隆官方仓库并构建 `goose` CLI：

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
cargo build --locked --release -p goose-cli
export PATH="$PWD/target/release:$PATH"
goose --version
```

如需将 GooseDB 嵌入 C、C++、Zig 或通过 `cgo` 调用，可编译 `goose-dataframe` 以生成 C11 动态库、静态库并配合头文件 `crates/goose-dataframe/include/goose.h` 使用：

```sh
cargo build --locked --release -p goose-dataframe
```

如果宿主机未安装本地 Rust 工具链，也可以使用仓库根目录 `Dockerfile` 中的 `cabi` 构建阶段直接导出 Linux C11 库与头文件：

```sh
docker build --target cabi --output dist .
```

完整的 16 个导出符号与内存所有权约定请参阅 [C ABI 与 Rust 嵌入](./embed/c-abi-and-rust.md)。

## 容器镜像与本地集群（Docker Compose）

带标签的版本同时向 GitHub Container Registry 发布多架构镜像（`linux/amd64`、`linux/arm64`：`ghcr.io/geeselabs/goosedb:<tag>`），可直接拉起带临时开发令牌的单节点 Coordinator：

```sh
docker run --rm -p 127.0.0.1:8080:8080 ghcr.io/geeselabs/goosedb:<tag> \
  serve --http 0.0.0.0:8080 --dev-token
```

仓库内置的 `deploy/compose.yaml` 默认拉取 GHCR 镜像并启动 1 个 Coordinator 与 2 个直连 TCP Worker，同时自动挂载 `http://127.0.0.1:8080/` 上的离线 Web Console；叠加 `deploy/compose.local.yaml` 可改为从本地源码构建：

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
# 拉取已发布镜像（例如 v1.0.0-rc1）
GOOSE_VERSION=v1.0.0-rc1 docker compose -f deploy/compose.yaml up -d

# 或从本地源码构建
docker compose -f deploy/compose.yaml -f deploy/compose.local.yaml up --build
```

默认只在本机回环地址发布服务。可以用 `GOOSE_HTTP_PORT=127.0.0.1:9090` 更改宿主机端口。默认客户端开发令牌为 `goose-dev-token`，集群内部 Worker 注册令牌为 `goose-dev-cluster-token`，均可在启动前通过环境变量 `GOOSE_CLIENT_TOKEN` 与 `GOOSE_CLUSTER_TOKEN` 覆盖。生产部署与多节点拓扑请参阅 [Coordinator 与 Worker 集群](./cluster/coordinator-and-workers.md)。

## TypeScript 与 Go 远程客户端

TypeScript 与 Go 远程 HTTP 客户端目前均作为零外部依赖的源码模块随仓库分发，尚未单独发布至 npm 或独立 Go 模块版本标签：

- **TypeScript 客户端（`sdks/typescript`）**：要求 `Node.js 24+`（基于原生 `fetch` 与 `JSON.rawJSON`），直接从检出的仓库导入 `./sdks/typescript/goose.ts`。
- **Go 客户端（`sdks/go`）**：要求 `Go 1.22+`（仅依赖 Go 标准库），在业务项目中通过 `go mod edit -replace` 指向本地克隆的 `sdks/go` 文件目录。

具体接入步骤与 SQL 类型映射规则请参阅 [TypeScript 与 Go 客户端](./embed/sdks.md)。
