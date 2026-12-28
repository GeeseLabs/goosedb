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

# Demo B: Same SQL seamlessly scaling from single-node local execution
# to a 1-coordinator + 2-worker GooseDB cluster.
#
# Generates a 4-file 2M-row Parquet dataset, executes an analytical query
# locally, launches 1 coordinator + 2 workers on loopback, executes the exact
# same SQL on the cluster, diffs both CSV outputs for 100% equality, and tears
# down every background process cleanly.

set -euo pipefail

resolve_goose() {
  if [ -n "${GOOSE_BIN:-}" ]; then
    printf '%s\n' "$GOOSE_BIN"
  elif command -v goose >/dev/null 2>&1; then
    command -v goose
  elif [ -x "./target/release/goose" ]; then
    printf '%s\n' "./target/release/goose"
  else
    echo "Error: goose binary not found. Put 'goose' on PATH or set GOOSE_BIN=/path/to/goose." >&2
    exit 1
  fi
}

GOOSE="$(resolve_goose)"
PORT="${GOOSE_DEMO_PORT:-18171}"
PART_ROWS="${PART_ROWS:-500000}"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/goosedb-demo-scale.XXXXXX")"
PIDS=()

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
  done
  wait 2>/dev/null || true
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

mkdir -p "$WORK_DIR/sales" "$WORK_DIR/coord-scratch" "$WORK_DIR/w1-scratch" "$WORK_DIR/w2-scratch"

echo "==> Demo B: Same SQL from Local Single-Node to 2-Worker Cluster"
echo "    binary:   ${GOOSE}"
echo "    endpoint: http://127.0.0.1:${PORT}"
echo

echo "[1/4] Generating 4-partition Parquet dataset ($((PART_ROWS * 4)) rows)..."
for p in 0 1 2 3; do
  start_id=$((p * PART_ROWS + 1))
  end_id=$(((p + 1) * PART_ROWS))
  "$GOOSE" sql --no-workspace -c "
  COPY (
    SELECT
      i AS order_id,
      'region_' || CAST(i % 8 AS VARCHAR) AS region,
      'category_' || CAST((i * 7) % 12 AS VARCHAR) AS category,
      CAST((i % 1000) + 1 AS DOUBLE) * 1.25 AS amount
    FROM generate_series(${start_id}, ${end_id}) AS t(i)
  ) TO '${WORK_DIR}/sales/part-${p}.parquet' WITH (FORMAT PARQUET);
  " >/dev/null
done

cat <<EOF > "$WORK_DIR/Goosefile"
[tables.sales]
uri = "${WORK_DIR}/sales"
format = "parquet"
EOF

SQL="SELECT region, category, COUNT(*) AS orders, ROUND(SUM(amount), 2) AS revenue FROM sales GROUP BY region, category ORDER BY revenue DESC, region ASC, category ASC LIMIT 10"

echo "[2/4] Running SQL locally (in-process single node)..."
"$GOOSE" sql -w "$WORK_DIR/Goosefile" --format csv --perf --timing -c "$SQL" \
  > "$WORK_DIR/local.csv" 2> "$WORK_DIR/local.err"
grep -E "White-Box Profile|Time:" "$WORK_DIR/local.err" | sed 's/^/  /'

echo
echo "[3/4] Launching 1 coordinator + 2 local workers..."
"$GOOSE" serve \
  -w "$WORK_DIR/Goosefile" \
  --http "127.0.0.1:${PORT}" \
  --scratch-dir "$WORK_DIR/coord-scratch" \
  --scale-out-threshold 1KiB \
  --max-local-scan 1KiB \
  >"$WORK_DIR/coord.log" 2>&1 &
PIDS+=($!)

ready=0
for _ in $(seq 1 60); do
  if curl -sf "http://127.0.0.1:${PORT}/readyz" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.25
done
if [ "$ready" -ne 1 ]; then
  echo "Coordinator failed to become ready:" >&2
  cat "$WORK_DIR/coord.log" >&2
  exit 1
fi

"$GOOSE" worker --id worker-1 --join "http://127.0.0.1:${PORT}" --scratch-dir "$WORK_DIR/w1-scratch" \
  --grant "r:${WORK_DIR}/sales" --threads 2 \
  >"$WORK_DIR/w1.log" 2>&1 &
PIDS+=($!)
"$GOOSE" worker --id worker-2 --join "http://127.0.0.1:${PORT}" --scratch-dir "$WORK_DIR/w2-scratch" \
  --grant "r:${WORK_DIR}/sales" --threads 2 \
  >"$WORK_DIR/w2.log" 2>&1 &
PIDS+=($!)

workers_ready=0
for _ in $(seq 1 60); do
  cluster_json="$(curl -sf "http://127.0.0.1:${PORT}/api/v1/cluster" 2>/dev/null || true)"
  worker_count="$(printf '%s' "$cluster_json" | { grep -o '"worker-[12]"' || true; } | sort -u | wc -l | tr -dc '0-9')"
  if [ "${worker_count:-0}" -ge 2 ]; then
    workers_ready=1
    break
  fi
  sleep 0.25
done
if [ "$workers_ready" -ne 1 ]; then
  echo "Workers failed to register with coordinator:" >&2
  cat "$WORK_DIR/coord.log" >&2
  exit 1
fi
echo "  cluster ready: 2 healthy workers attached (worker-1, worker-2)"

echo
echo "[4/4] Running the exact same SQL on the 2-worker cluster and verifying equality..."
"$GOOSE" sql --no-workspace --connect "http://127.0.0.1:${PORT}" --format csv --perf --timing -c "$SQL" \
  > "$WORK_DIR/cluster.csv" 2> "$WORK_DIR/cluster.err"
grep -E "White-Box Profile|Time:" "$WORK_DIR/cluster.err" | sed 's/^/  /'

diff -u "$WORK_DIR/local.csv" "$WORK_DIR/cluster.csv"
echo
echo "Top 5 rows (100% identical between local single-node and 2-worker cluster):"
head -n 6 "$WORK_DIR/cluster.csv" | sed 's/^/  /'
echo
echo "PASS: Local and distributed outputs match byte-for-byte; shutting down all processes."
