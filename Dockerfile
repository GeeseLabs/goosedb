# Multi-stage build for Linux amd64 and arm64. The default target runs Goose.
FROM rust:1-slim-bookworm AS builder

# The Linux allocator builds jemalloc from source, and aws-lc-sys builds with cmake and perl.
RUN apt-get update \
    && apt-get install -y --no-install-recommends make cmake perl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock README.md ./
COPY .cargo ./.cargo
COPY crates ./crates
COPY xtask ./xtask

RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked -p goose-cli -p goose-dataframe \
    && mkdir -p /out \
    && cp target/release/goose target/release/libgoose_dataframe.so target/release/libgoose_dataframe.a /out/

# Export the C libraries and public header with docker build --target cabi --output dist .
FROM scratch AS cabi

COPY --from=builder /out/libgoose_dataframe.so /out/libgoose_dataframe.a /lib/
COPY --from=builder /src/crates/goose-dataframe/include/goose.h /include/goose.h

# Shared runtime layer for both images: the CLI entry point is the same whether
# the binary was compiled here or copied from a release archive.
FROM debian:bookworm-slim AS base

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home goose \
    && install -d -o goose -g goose -m 0700 /scratch \
    && cat <<'EOF' > /usr/local/bin/goose-healthcheck
#!/bin/sh
set -eu

[ -r /proc/1/cmdline ] || exit 1

tr '\0' '\n' < /proc/1/cmdline | {
    role=""
    http_addr="${GOOSE_HTTP_ADDR:-}"
    expect_http=0
    skip_val=0
    idx=0
    while IFS= read -r arg || [ -n "$arg" ]; do
        idx=$((idx + 1))
        [ "$idx" -eq 1 ] && continue
        if [ "$expect_http" -eq 1 ]; then
            http_addr="$arg"
            expect_http=0
            continue
        fi
        if [ "$skip_val" -eq 1 ]; then
            skip_val=0
            continue
        fi
        case "$arg" in
            --http) expect_http=1 ;;
            --http=*) http_addr="${arg#--http=}" ;;
            -w|--workspace|--profile|--log-level|--log-format|--config) skip_val=1 ;;
            serve|worker) [ -z "$role" ] && role="$arg" ;;
        esac
    done

    if [ "$role" != "serve" ]; then
        exit 0
    fi

    port="${http_addr##*:}"
    case "$port" in
        ""|*[!0-9]*) port="8080" ;;
    esac
    exec curl -fsS "http://127.0.0.1:${port}/healthz" >/dev/null
}
EOF
RUN chmod 0755 /usr/local/bin/goose-healthcheck

USER goose
WORKDIR /home/goose

# HTTP and Console and an optional fixed reverse-worker TCP port.
EXPOSE 8080 9001

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/goose-healthcheck"]

ENTRYPOINT ["/usr/local/bin/goose"]
CMD ["serve", "--http", "0.0.0.0:8080"]

# Release image built from the binaries the release workflow already produced,
# instead of compiling them again here. The build context must contain
# `dist/amd64/goose` and `dist/arm64/goose`; `TARGETARCH` picks one, so a
# multi-architecture build copies files instead of compiling Rust under
# emulation. Build it with `--target release`.
FROM scratch AS release-binaries

ARG TARGETARCH
COPY dist/${TARGETARCH}/goose /goose

FROM base AS release

COPY --from=release-binaries /goose /usr/local/bin/goose

# The default target: compiled in this build.
FROM base AS runtime

COPY --from=builder /out/goose /usr/local/bin/goose
