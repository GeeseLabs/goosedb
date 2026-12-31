---
title: Installation & Platforms
description: Installation options for pygoose wheels on PyPI, building the goose CLI and C11 library from source, running Docker Compose clusters, and importing TypeScript and Go clients.
---

# Installation & Platforms

Install the `pygoose` wheel for in-process SQL or an HTTP client. To start a coordinator or run SQL from a terminal, install the `goose` CLI or use Docker Compose. The Python wheel does not install the CLI.

While `v1.0` is in release candidate (`v1.0.0-rc1`), pass `--pre` to `pip` and `install.sh` (or pin `GOOSE_VERSION=v1.0.0-rc1`). To run local source builds of the CLI and Python bindings together, see [From local to cluster](./local-to-cluster.md).

## Installation options

| Component | Distribution | Supported Platforms & Requirements | Install / Build Command |
| --- | --- | --- | --- |
| **Python (`pygoose`)** | PyPI prebuilt wheels | Python `3.10+`, zero Python dependencies; Linux `x86_64` & `aarch64` (`glibc >= 2.28`), macOS `14+` Apple silicon (`arm64`), Windows `x86_64` (`win_amd64`) | `pip install --pre pygoose` |
| **CLI (`goose`)** | GitHub Releases archives or source build (`goose-cli`) | Linux `x86_64`/`aarch64` (`glibc >= 2.28` or static `musl`), macOS `14+` `arm64`, Windows `x86_64` (`msvc`); source requires Rust `1.98.0+` | `curl -fsSL https://goosedb.org/install.sh \| sh -s -- --pre` or download `goose-<tag>-<target>.{tar.gz,zip}` |
| **Coordinator & Worker Cluster** | GHCR multi-arch image or Docker Compose (`deploy/compose.yaml`) | Linux `amd64`/`arm64` containers; Docker Engine with Compose plugin | `docker pull ghcr.io/geeselabs/goosedb:<tag>` or `docker compose -f deploy/compose.yaml -f deploy/compose.local.yaml up --build` |
| **Rust & C11 ABI (`goose.h`)** | GitHub Releases C SDK archives or source build (`goose-dataframe`) | Linux `x86_64`/`aarch64` (`glibc >= 2.28`), macOS `14+` `arm64`, Windows `x86_64` (`msvc`); source requires Rust `1.98.0+` or Docker | Download `libgoose_dataframe-<tag>-<target>.{tar.gz,zip}` or `cargo build --locked --release -p goose-dataframe` |
| **TypeScript HTTP Client** | In-repository module (`sdks/typescript`) | Node.js `24+` (zero npm runtime dependencies) | Import `sdks/typescript/goose.ts` from checkout |
| **Go HTTP Client** | In-repository module (`sdks/go`) | Go `1.22+` (standard library only) | `go mod edit -replace` to local `sdks/go` |

## 1. Python (`pygoose` from PyPI)

`pygoose` bundles the native `libgoose_dataframe` engine inside platform wheels and requires zero third-party Python packages (pass `--pre` while `v1.0` is in release candidate):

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

You can also install with `uv pip install --prerelease=allow pygoose`. Optional Apache Arrow consumers such as `pyarrow`, `polars`, and `pandas` interoperate zero-copy through the Arrow PyCapsule C Stream interface when installed in the same environment.

On platforms without a prebuilt native wheel, `pygoose` can still connect to remote `goose serve` coordinators over Python's standard HTTP library when built with `GOOSE_NO_BUNDLE_LIB=1`, or load a locally compiled library via `GOOSE_LIB_PATH`.

## 2. `goose` CLI (Prebuilt Binaries or Source)

Tagged releases publish prebuilt CLI archives with `SHA256SUMS` on [GitHub Releases](https://github.com/GeeseLabs/GooseDB/releases) for:

- Linux `glibc >= 2.28`: `goose-<tag>-x86_64-unknown-linux-gnu.tar.gz`, `goose-<tag>-aarch64-unknown-linux-gnu.tar.gz`
- Linux static `musl` (zero shared library dependencies, for Alpine/containers/older distros): `goose-<tag>-x86_64-unknown-linux-musl.tar.gz`, `goose-<tag>-aarch64-unknown-linux-musl.tar.gz`
- macOS 14+ Apple silicon: `goose-<tag>-aarch64-apple-darwin.tar.gz`
- Windows x64 (`msvc`): `goose-<tag>-x86_64-pc-windows-msvc.zip`

Install the SHA-256-verified binary into `~/.local/bin` on Linux and macOS (auto-detecting `musl` on Alpine, or forcing it with `GOOSE_LIBC=musl`; pass `--pre` for release candidates or pin `GOOSE_VERSION=v1.0.0-rc1`):

```sh
curl -fsSL https://goosedb.org/install.sh | sh -s -- --pre
```

To build the `goose` binary from source (requires **Rust 1.98.0 or newer**):

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
cargo build --locked --release -p goose-cli
export PATH="$PWD/target/release:$PATH"
goose --version
```

The single `goose` executable provides local and remote SQL, pure piped TSV, `-o` exports, inline TUI REPL, and offline profiling (`goose --perf` / `--perf-out`), alongside `Goosefile.toml` validation (`goose workspace`), remote job management (`goose job`), remote Flock operations (`goose flock`), local Web Console (`goose ui`), MCP stdio tools (`goose mcp`), the HTTP coordinator (`goose serve`), and stateless workers (`goose worker`).

## 3. Docker Images & Local Cluster (Docker Compose)

Tagged releases publish multi-architecture (`linux/amd64`, `linux/arm64`) container images to GitHub Container Registry (`ghcr.io/geeselabs/goosedb:<tag>`). For a quick single-container coordinator with an ephemeral development token:

```sh
docker run --rm -p 127.0.0.1:8080:8080 ghcr.io/geeselabs/goosedb:<tag> \
  serve --http 0.0.0.0:8080 --dev-token
```

From a repository checkout, start a 3-node cluster (1 coordinator and 2 direct-TCP workers) without installing a local Rust toolchain:

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
# Pull published GHCR image (for example v1.0.0-rc1)
GOOSE_VERSION=v1.0.0-rc1 docker compose -f deploy/compose.yaml up -d

# Or build from your local checkout
docker compose -f deploy/compose.yaml -f deploy/compose.local.yaml up --build
```

The default host binding is loopback. To change it, set `GOOSE_HTTP_PORT` to a host address and port, such as `127.0.0.1:9090`. Once healthy, open `http://127.0.0.1:8080` in a browser and unlock the embedded Web Console with the default local token `goose-dev-token`. Override `GOOSE_CLIENT_TOKEN` and `GOOSE_CLUSTER_TOKEN` before exposing the port beyond localhost.

## 4. Rust Crate & C11 Library (`libgoose_dataframe`)

Tagged releases publish prebuilt C SDK archives on [GitHub Releases](https://github.com/GeeseLabs/GooseDB/releases):

- Linux (`glibc >= 2.28`) & macOS 14+ Apple silicon: `libgoose_dataframe-<tag>-<target>.tar.gz` (`lib/libgoose_dataframe.{so,dylib}`, `lib/libgoose_dataframe.a`, `include/goose.h`)
- Windows x64 (`msvc`): `libgoose_dataframe-<tag>-x86_64-pc-windows-msvc.zip` (`goose_dataframe.dll`, import/static libs, `include/goose.h`)

To embed GooseDB in Rust applications from a workspace or git checkout, or compile the 16-symbol C11 shared and static libraries matching `crates/goose-dataframe/include/goose.h` from source:

```sh
cargo build --locked --release -p goose-dataframe
```

The build writes `libgoose_dataframe.so` (Linux) or `libgoose_dataframe.dylib` (macOS) and `libgoose_dataframe.a` under `target/release/`. To export Linux C11 libraries and `goose.h` into `./dist` using Docker without a local Rust toolchain:

```sh
docker build --target cabi --output dist .
```

## 5. TypeScript & Go Remote Clients

Until tagged package releases begin on npm and Go module proxies, reference the zero-dependency HTTP clients directly from a repository checkout:

- **TypeScript (`sdks/typescript`)**: Import `connect` from `./sdks/typescript/goose.ts` on Node.js `24+`.
- **Go (`sdks/go`)**: Map `github.com/GeeseLabs/GooseDB/sdks/go` to your local `sdks/go` directory with `go mod edit -replace`.

See [TypeScript & Go Clients](./embed/sdks.md) for connection, parameter binding, and streaming examples.
