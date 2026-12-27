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

set -euo pipefail
cd "$(dirname "$0")/.."
docker compose exec -T \
  -e GOOSE_TOKEN="${GOOSE_CLIENT_TOKEN:-goose-lakehouse-client-token}" \
  goose goose sql --no-config --no-workspace --connect http://127.0.0.1:8080 \
  -c 'SELECT * FROM curated.default.regional_revenue_view ORDER BY region, tier'
profile_args=()
if [[ -n "${GOOSE_PROFILE:-}" ]]; then
  profile_args+=(--profile "$GOOSE_PROFILE")
fi
docker compose exec -T gooseflow gooseflow status /etc/gooseflow/models.sql -w /etc/goose/Goosefile.toml "${profile_args[@]}"
