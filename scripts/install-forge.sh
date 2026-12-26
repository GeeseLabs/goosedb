#!/usr/bin/env bash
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

# Downloads, verifies (pinned SHA-256 + OpenSSH Ed25519 signatures), and installs
# a pinned 0xtlt/forge release for Linux x86_64 CI runs.
set -euo pipefail

FORGE_VERSION="${CI_FORGE_VERSION:-v0.2.4}"
FORGE_HOME="${FORGE_HOME:-$HOME/.forge}"
RUST_TOOLCHAIN="${RUST_TOOLCHAIN:-1.100.1}"

readonly EXPECTED_VERSION="v0.2.4"
readonly EXPECTED_TARBALL="forge-${EXPECTED_VERSION}-x86_64-unknown-linux-gnu.tar.gz"
readonly EXPECTED_SHA256="6b0e6654b2be9ce35cd112b078bda54972a7f4a0f5c24d34181b5aef10d503fd"
readonly SIGNER_IDENTITY="releases@forge.prismsdk.dev"
readonly ALLOWED_SIGNER='releases@forge.prismsdk.dev namespaces="file" ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIPxKcLxTyESB03w5BRvfMhwcy0bmDVygSPo6IH/Ulu2f'

if [[ "$(uname -s)" != "Linux" || "$(uname -m)" != "x86_64" ]]; then
  echo "install-forge.sh only supports Linux x86_64 runners" >&2
  exit 1
fi

if [[ "${FORGE_VERSION}" != "${EXPECTED_VERSION}" ]]; then
  echo "install-forge.sh requires updating EXPECTED_SHA256 when changing CI_FORGE_VERSION (got ${FORGE_VERSION}, expected ${EXPECTED_VERSION})" >&2
  exit 1
fi

BASE_URL="https://github.com/0xtlt/forge/releases/download/${FORGE_VERSION}"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

download() {
  local name="$1"
  curl --proto '=https' --tlsv1.2 -fsSL --retry 3 --retry-delay 2 \
    -o "${WORK_DIR}/${name}" "${BASE_URL}/${name}"
}

download "${EXPECTED_TARBALL}"
download "${EXPECTED_TARBALL}.sig"
download "SHA256SUMS.txt"
download "SHA256SUMS.txt.sig"

printf '%s\n' "${ALLOWED_SIGNER}" > "${WORK_DIR}/allowed_signers"

ssh-keygen -Y verify \
  -f "${WORK_DIR}/allowed_signers" \
  -I "${SIGNER_IDENTITY}" \
  -n file \
  -s "${WORK_DIR}/SHA256SUMS.txt.sig" < "${WORK_DIR}/SHA256SUMS.txt"

ssh-keygen -Y verify \
  -f "${WORK_DIR}/allowed_signers" \
  -I "${SIGNER_IDENTITY}" \
  -n file \
  -s "${WORK_DIR}/${EXPECTED_TARBALL}.sig" < "${WORK_DIR}/${EXPECTED_TARBALL}"

(
  cd "${WORK_DIR}"
  grep -F "  ${EXPECTED_TARBALL}" SHA256SUMS.txt | sha256sum -c -
  printf '%s  %s\n' "${EXPECTED_SHA256}" "${EXPECTED_TARBALL}" | sha256sum -c -
)

EXTRACT_DIR="${WORK_DIR}/extract"
mkdir -p "${EXTRACT_DIR}"
tar -xzf "${WORK_DIR}/${EXPECTED_TARBALL}" -C "${EXTRACT_DIR}"

rm -rf "${FORGE_HOME}"
mkdir -p "${FORGE_HOME}"
if [[ -x "${EXTRACT_DIR}/bin/forge" ]]; then
  cp -a "${EXTRACT_DIR}/." "${FORGE_HOME}/"
else
  TOP_DIR="$(find "${EXTRACT_DIR}" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
  if [[ -n "${TOP_DIR}" && -x "${TOP_DIR}/bin/forge" ]]; then
    cp -a "${TOP_DIR}/." "${FORGE_HOME}/"
  elif [[ -x "${EXTRACT_DIR}/forge" ]]; then
    mkdir -p "${FORGE_HOME}/bin"
    cp -a "${EXTRACT_DIR}/." "${FORGE_HOME}/bin/"
  else
    echo "Unexpected archive layout in ${EXPECTED_TARBALL}" >&2
    exit 1
  fi
fi

if [[ ! -x "${FORGE_HOME}/bin/forge" ]]; then
  echo "Missing executable ${FORGE_HOME}/bin/forge after extraction" >&2
  exit 1
fi

export PATH="${FORGE_HOME}/bin:${PATH}"
if [[ -n "${GITHUB_PATH:-}" ]]; then
  printf '%s\n' "${FORGE_HOME}/bin" >> "${GITHUB_PATH}"
fi

forge --version
forge "+${RUST_TOOLCHAIN}" doctor
