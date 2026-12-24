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
#
# Version resolution policy:
#   1. Explicit `--version <TAG>` or `GOOSE_VERSION=<TAG>` installs that exact tag.
#   2. `--pre` / `--prerelease` (or `GOOSE_PRERELEASE=1`) installs the newest published
#      release tag including release candidates (for example `v1.0.0-rc1`).
#   3. Default (no flags) resolves the latest stable release via GitHub `/releases/latest`
#      (which skips GitHub prereleases).
#
# Usage:
#   curl -fsSL https://goosedb.org/install.sh | sh
#   curl -fsSL https://goosedb.org/install.sh | sh -s -- --pre
#   curl -fsSL https://goosedb.org/install.sh | sh -s -- --version v1.0.0-rc1
#   GOOSE_VERSION=v1.0.0-rc1 GOOSE_INSTALL_DIR=/usr/local/bin GOOSE_LIBC=musl sh install.sh

set -eu

REPO="GeeseLabs/GooseDB"
INSTALL_DIR="${GOOSE_INSTALL_DIR:-${HOME}/.local/bin}"
ALLOW_PRE="${GOOSE_PRERELEASE:-0}"
REQUESTED_VERSION="${GOOSE_VERSION:-}"

say() {
    printf '%s\n' "$*"
}

err() {
    printf 'goose-install: %s\n' "$*" >&2
    exit 1
}

usage() {
    cat <<'EOF'
Install the prebuilt GooseDB CLI (`goose`) from GitHub Releases.

Usage:
  install.sh [--pre | --prerelease] [--version <TAG>] [--install-dir <DIR>] [-h | --help]

Options:
  --pre, --prerelease    Install the newest release including prereleases (e.g. v1.0.0-rc1).
                         Also enabled by GOOSE_PRERELEASE=1.
  --version <TAG>        Install an explicit release tag (e.g. v1.0.0-rc1 or v1.0.0).
                         Also set via GOOSE_VERSION=<TAG>.
  --install-dir <DIR>    Destination directory (default: $GOOSE_INSTALL_DIR or ~/.local/bin).
  -h, --help             Show this help message.

Environment variables:
  GOOSE_VERSION          Explicit release tag (overrides --pre and default stable lookup).
  GOOSE_PRERELEASE=1     Include prereleases when GOOSE_VERSION is unset.
  GOOSE_INSTALL_DIR      Destination directory (default: ~/.local/bin).
  GOOSE_LIBC             Override Linux libc target ('gnu' or 'musl').
EOF
}

need_cmd() {
    command -v "$1" >/dev/null 2>&1 || err "required command not found: $1"
}

parse_args() {
    while [ "$#" -gt 0 ]; do
        case "$1" in
            --pre | --prerelease)
                ALLOW_PRE="1"
                shift
                ;;
            --version)
                [ "$#" -ge 2 ] && [ -n "$2" ] || err "missing value for --version"
                REQUESTED_VERSION="$2"
                shift 2
                ;;
            --version=*)
                REQUESTED_VERSION="${1#--version=}"
                [ -n "$REQUESTED_VERSION" ] || err "missing value for --version"
                shift
                ;;
            --install-dir)
                [ "$#" -ge 2 ] && [ -n "$2" ] || err "missing value for --install-dir"
                INSTALL_DIR="$2"
                shift 2
                ;;
            --install-dir=*)
                INSTALL_DIR="${1#--install-dir=}"
                [ -n "$INSTALL_DIR" ] || err "missing value for --install-dir"
                shift
                ;;
            -h | --help)
                usage
                exit 0
                ;;
            *)
                err "unknown argument: $1 (run with --help for usage)"
                ;;
        esac
    done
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
            err "no prebuilt goose binary for ${os}/${arch}. On Windows x64, download goose-<tag>-x86_64-pc-windows-msvc.zip from GitHub Releases; otherwise install 'pip install --pre pygoose' or build from source: https://goosedb.org/guide/installation"
            ;;
    esac
}

validate_tag() {
    raw="$1"
    case "$raw" in
        v*) requested="$raw" ;;
        *) requested="v${raw}" ;;
    esac
    case "$requested" in
        v[0-9]*)
            case "$requested" in
                *[!0-9A-Za-z._-]*)
                    err "invalid release tag '${raw}' (expected a tag such as v1.0.0 or v1.0.0-rc1)"
                    ;;
                *)
                    printf '%s\n' "$requested"
                    ;;
            esac
            ;;
        *)
            err "invalid release tag '${raw}' (expected a tag such as v1.0.0 or v1.0.0-rc1)"
            ;;
    esac
}

resolve_prerelease_version() {
    # GitHub's Atom feed lists all published releases (including prereleases) in newest-first order
    # without hitting the unauthenticated REST API rate limit.
    atom="$(curl -fsSL "https://github.com/${REPO}/releases.atom")" \
        || err "failed to fetch release feed from https://github.com/${REPO}/releases.atom"
    tag="$(printf '%s\n' "$atom" | awk '
        match($0, /\/releases\/tag\/v[0-9][0-9A-Za-z._-]*/) {
            s = substr($0, RSTART + 14, RLENGTH - 14)
            print s
            exit
        }
    ')"
    [ -n "$tag" ] || err "no published release or prerelease found in https://github.com/${REPO}/releases.atom"
    validate_tag "$tag"
}

resolve_version() {
    if [ -n "$REQUESTED_VERSION" ]; then
        validate_tag "$REQUESTED_VERSION"
        return
    fi

    case "$ALLOW_PRE" in
        1 | true | TRUE | yes | YES)
            resolve_prerelease_version
            return
            ;;
    esac

    latest_url="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest")" \
        || err "failed to resolve latest GooseDB release tag"
    tag="${latest_url##*/}"
    case "$tag" in
        v[0-9]*) printf '%s\n' "$tag" ;;
        *)
            err "no stable release found at ${latest_url}. To install the latest prerelease, pass '--pre' (or set GOOSE_VERSION=v1.0.0-rc1)"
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
    parse_args "$@"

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

    if [ -z "$REQUESTED_VERSION" ]; then
        case "$ALLOW_PRE" in
            1 | true | TRUE | yes | YES) ;;
            *)
                say "Note: default installs track stable GitHub Releases. Pass '--pre' (or GOOSE_VERSION=v1.0.0-rc1) for release candidates."
                ;;
        esac
    fi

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
