#!/bin/sh
# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Install the prebuilt GooseDB CLI (`goose`) from GitHub Releases.
# Usage:
#   curl -fsSL https://goosedb.org/install.sh | sh
#   GOOSE_VERSION=v1.0.0-rc1 sh install.sh
#   GOOSE_VERSION=v1.0.0 GOOSE_INSTALL_DIR=/usr/local/bin GOOSE_LIBC=musl sh install.sh

set -eu

REPO="GeeseLabs/GooseDB"
INSTALL_DIR="${GOOSE_INSTALL_DIR:-${HOME}/.local/bin}"

say() {
    printf '%s\n' "$*"
}

err() {
    printf 'goose-install: %s\n' "$*" >&2
    exit 1
}

need_cmd() {
    command -v "$1" >/dev/null 2>&1 || err "required command not found: $1"
}

detect_linux_libc() {
    if [ -n "${GOOSE_LIBC:-}" ]; then
        case "$GOOSE_LIBC" in
            gnu | musl)
                printf '%s\n' "$GOOSE_LIBC"
                return
                ;;
            *)
                err "unsupported GOOSE_LIBC='${GOOSE_LIBC}' (expected 'gnu' or 'musl')"
                ;;
        esac
    fi

    if [ -f /etc/alpine-release ]; then
        printf '%s\n' "musl"
        return
    fi

    if command -v ldd >/dev/null 2>&1; then
        ldd_out="$(ldd --version 2>&1 || true)"
        if printf '%s\n' "$ldd_out" | grep -qi musl; then
            printf '%s\n' "musl"
            return
        fi
        if printf '%s\n' "$ldd_out" | grep -Eqi 'glibc|gnu libc'; then
            printf '%s\n' "gnu"
            return
        fi
    fi

    for loader in /lib/ld-musl-*.so.1 /usr/lib/ld-musl-*.so.1; do
        if [ -e "$loader" ]; then
            printf '%s\n' "musl"
            return
        fi
    done

    printf '%s\n' "gnu"
}

detect_target() {
    os="$(uname -s)"
    arch="$(uname -m)"
    case "${os}:${arch}" in
        Linux:x86_64 | Linux:amd64)
            libc="$(detect_linux_libc)"
            printf 'x86_64-unknown-linux-%s\n' "$libc"
            ;;
        Linux:aarch64 | Linux:arm64)
            libc="$(detect_linux_libc)"
            printf 'aarch64-unknown-linux-%s\n' "$libc"
            ;;
        Darwin:arm64 | Darwin:aarch64)
            printf '%s\n' "aarch64-apple-darwin"
            ;;
        *)
            err "no prebuilt goose binary for ${os}/${arch}. Install Python bindings with 'pip install pygoose' or build from source: https://goosedb.org/guide/installation"
            ;;
    esac
}

resolve_version() {
    if [ -n "${GOOSE_VERSION:-}" ]; then
        case "$GOOSE_VERSION" in
            v*) requested="$GOOSE_VERSION" ;;
            *) requested="v${GOOSE_VERSION}" ;;
        esac
        case "$requested" in
            v[0-9]*)
                case "$requested" in
                    *[!0-9A-Za-z._-]*)
                        err "invalid GOOSE_VERSION='${GOOSE_VERSION}' (expected a tag such as v1.0.0 or v1.0.0-rc1)"
                        ;;
                    *)
                        printf '%s\n' "$requested"
                        return
                        ;;
                esac
                ;;
            *)
                err "invalid GOOSE_VERSION='${GOOSE_VERSION}' (expected a tag such as v1.0.0 or v1.0.0-rc1)"
                ;;
        esac
    fi

    latest_url="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest")" \
        || err "failed to resolve latest GooseDB release tag"
    tag="${latest_url##*/}"
    case "$tag" in
        v[0-9]*) printf '%s\n' "$tag" ;;
        *)
            err "no stable release found at ${latest_url}. To install a prerelease, set GOOSE_VERSION (for example: GOOSE_VERSION=v1.0.0-rc1)"
            ;;
    esac
}

verify_sha256() {
    archive_name="$1"
    archive_path="$2"
    sums_path="$3"

    expected="$(awk -v name="$archive_name" '$2 == name || $2 == "*" name { print $1; exit }' "$sums_path")"
    [ -n "$expected" ] || err "checksum entry for ${archive_name} not found in SHA256SUMS"

    if command -v sha256sum >/dev/null 2>&1; then
        actual="$(sha256sum "$archive_path" | awk '{ print $1 }')"
    elif command -v shasum >/dev/null 2>&1; then
        actual="$(shasum -a 256 "$archive_path" | awk '{ print $1 }')"
    else
        err "neither sha256sum nor shasum is available to verify download integrity"
    fi

    [ "$actual" = "$expected" ] || err "SHA-256 mismatch for ${archive_name} (expected ${expected}, got ${actual})"
}

main() {
    need_cmd curl
    need_cmd tar
    need_cmd awk

    target="$(detect_target)"
    version="$(resolve_version)"
    archive="goose-${version}-${target}.tar.gz"
    base_url="https://github.com/${REPO}/releases/download/${version}"

    tmp_dir="$(mktemp -d)"
    trap 'rm -rf "$tmp_dir"' EXIT INT HUP TERM

    say "Installing goose ${version} (${target})..."
    curl -fsSL "${base_url}/${archive}" -o "${tmp_dir}/${archive}" \
        || err "failed to download ${base_url}/${archive}"
    curl -fsSL "${base_url}/SHA256SUMS" -o "${tmp_dir}/SHA256SUMS" \
        || err "failed to download ${base_url}/SHA256SUMS"

    verify_sha256 "$archive" "${tmp_dir}/${archive}" "${tmp_dir}/SHA256SUMS"

    tar -xzf "${tmp_dir}/${archive}" -C "$tmp_dir" goose
    mkdir -p "$INSTALL_DIR"
    chmod 755 "${tmp_dir}/goose"
    mv -f "${tmp_dir}/goose" "${INSTALL_DIR}/goose"

    installed_ver="$("${INSTALL_DIR}/goose" --version)"
    say "Installed ${installed_ver} to ${INSTALL_DIR}/goose"

    case ":${PATH}:" in
        *":${INSTALL_DIR}:"*) ;;
        *)
            say ""
            say "Add ${INSTALL_DIR} to your PATH to run 'goose' directly:"
            say "  export PATH=\"${INSTALL_DIR}:\$PATH\""
            ;;
    esac

    say ""
    say "Try a built-in query:"
    say "  goose sql \"SELECT r_name FROM sample.tpch.region ORDER BY 1\""
}

main "$@"
