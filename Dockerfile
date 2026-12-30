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
    config="${GOOSE_SERVER_CONFIG:-${GOOSE_CONFIG:-}}"
    expect=""
    idx=0
    while IFS= read -r arg || [ -n "$arg" ]; do
        idx=$((idx + 1))
        [ "$idx" -eq 1 ] && continue
        if [ -n "$expect" ]; then
            case "$expect" in
                http) http_addr="$arg" ;;
                config) config="$arg" ;;
            esac
            expect=""
            continue
        fi
        case "$arg" in
            --http|--listen|--bind) expect=http ;;
            --http=*|--listen=*|--bind=*) http_addr="${arg#*=}" ;;
            --config) expect=config ;;
            --config=*) config="${arg#*=}" ;;
            -w|--workspace|--profile|--log-level|--log-format) expect=skip ;;
            serve|worker) [ -z "$role" ] && role="$arg" ;;
        esac
    done

    if [ "$role" != "serve" ]; then
        exit 0
    fi

    # Match serve's CLI > environment > [server].http > loopback precedence.
    if [ -z "$http_addr" ] && [ -n "$config" ] && [ -r "$config" ]; then
        http_addr=$(awk -F "[\"']" '
            /^[[:space:]]*\[/ { server = /^[[:space:]]*\[[[:space:]]*server[[:space:]]*\]/ }
            server && /^[[:space:]]*http[[:space:]]*=/ { print $2; exit }
        ' < "$config")
    fi
    http_addr="${http_addr:-127.0.0.1:8080}"
    case "$http_addr" in
        0.0.0.0:*) http_addr="127.0.0.1:${http_addr##*:}" ;;
        '[::]:'*) http_addr="[::1]:${http_addr##*:}" ;;
    esac
    exec curl -gfsS --noproxy '*' "http://${http_addr}/healthz" >/dev/null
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
# Use serve's loopback default. Set GOOSE_HTTP_ADDR and auth to publish HTTP.
CMD ["serve"]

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
