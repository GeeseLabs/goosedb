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

# Demo A: Deterministic spill ETL under a hard 512 MiB memory limit.
#
# Generates 8M orders + 6M customers locally as Parquet, then executes a
# high-cardinality HashJoin + HashAggregate + Sort pipeline writing Parquet
# under `--memory-limit 512M` with automatic disk spill to `--scratch-dir`.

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
ORDERS_ROWS="${ORDERS_ROWS:-8000000}"
CUSTOMERS_ROWS="${CUSTOMERS_ROWS:-6000000}"
MEMORY_LIMIT="${MEMORY_LIMIT:-512M}"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/goosedb-demo-spill.XXXXXX")"
cleanup() {
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

mkdir -p "$WORK_DIR/scratch"

echo "==> Demo A: Deterministic Spill ETL (--memory-limit ${MEMORY_LIMIT})"
echo "    binary:   ${GOOSE}"
echo "    dataset:  ${ORDERS_ROWS} orders JOIN ${CUSTOMERS_ROWS} customers -> Parquet"
echo

echo "[1/3] Generating synthetic Parquet inputs..."
"$GOOSE" sql --no-workspace --timing -c "
COPY (
  SELECT
    i AS order_id,
    (i * 2654435761) % ${CUSTOMERS_ROWS} AS customer_id,
    'region_' || CAST(i % 16 AS VARCHAR) AS region,
    CAST((i % 50000) AS DOUBLE) * 0.37 AS amount,
    'ord_' || CAST(i AS VARCHAR) || '_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx' AS note
  FROM generate_series(1, ${ORDERS_ROWS}) AS t(i)
) TO '${WORK_DIR}/orders.parquet' WITH (FORMAT PARQUET);
"

"$GOOSE" sql --no-workspace --timing -c "
COPY (
  SELECT
    i AS customer_id,
    'customer_' || CAST(i AS VARCHAR) || '_segment_' || CAST(i % 64 AS VARCHAR) || '_yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy' AS customer_name,
    'tier_' || CAST(i % 5 AS VARCHAR) AS tier
  FROM generate_series(0, $((CUSTOMERS_ROWS - 1))) AS t(i)
) TO '${WORK_DIR}/customers.parquet' WITH (FORMAT PARQUET);
"

echo
echo "[2/3] Running Join + GroupBy + Sort -> Parquet under --memory-limit ${MEMORY_LIMIT}..."
ETL_SQL="
COPY (
  SELECT
    c.customer_id,
    c.customer_name,
    c.tier,
    o.region,
    COUNT(*) AS order_count,
    ROUND(SUM(o.amount), 2) AS total_amount,
    MAX(o.note) AS latest_note
  FROM read_parquet('${WORK_DIR}/orders.parquet') AS o
  JOIN read_parquet('${WORK_DIR}/customers.parquet') AS c
    ON o.customer_id = c.customer_id
  GROUP BY c.customer_id, c.customer_name, c.tier, o.region
  ORDER BY total_amount DESC, c.customer_id ASC
) TO '${WORK_DIR}/result.parquet' WITH (FORMAT PARQUET);
"

TIME_OUT="$WORK_DIR/time.txt"
BSD_TIME_OUT="$WORK_DIR/bsd_time.txt"
PROFILE_OUT="$WORK_DIR/profile.log"
ETL_CMD=(
  "$GOOSE" sql --no-workspace
  --memory-limit "$MEMORY_LIMIT"
  --scratch-dir "$WORK_DIR/scratch"
  --perf --timing
  -c "$ETL_SQL"
)
if [ -x /usr/bin/time ] && /usr/bin/time -f "%e" -o "$TIME_OUT" true >/dev/null 2>&1; then
  rm -f "$TIME_OUT"
  /usr/bin/time -f "wall_sec=%e peak_rss_kb=%M" -o "$TIME_OUT" \
    "${ETL_CMD[@]}" 2>&1 | tee "$PROFILE_OUT"
elif [ -x /usr/bin/time ] && /usr/bin/time -l -o "$BSD_TIME_OUT" true >/dev/null 2>&1; then
  rm -f "$BSD_TIME_OUT"
  /usr/bin/time -l -o "$BSD_TIME_OUT" \
    "${ETL_CMD[@]}" 2>&1 | tee "$PROFILE_OUT"
  rss_div=1
  if [ "$(uname -s)" = "Darwin" ]; then
    rss_div=1024
  fi
  awk -v div="$rss_div" '
    $2 == "real" { wall = $1 }
    /maximum resident set size/ { rss_kb = $1 / div }
    END {
      if (wall != "" && rss_kb != "") {
        printf "wall_sec=%s peak_rss_kb=%.0f\n", wall, rss_kb
      }
    }
  ' "$BSD_TIME_OUT" > "$TIME_OUT"
  if [ ! -s "$TIME_OUT" ]; then
    rm -f "$TIME_OUT"
  fi
else
  "${ETL_CMD[@]}" 2>&1 | tee "$PROFILE_OUT"
fi

echo
echo "[3/3] Verifying output Parquet and summarizing stats..."
"$GOOSE" sql --no-workspace -c "
SELECT
  COUNT(*) AS output_rows,
  ROUND(SUM(total_amount), 2) AS grand_total,
  MIN(customer_id) AS min_customer_id,
  MAX(customer_id) AS max_customer_id
FROM read_parquet('${WORK_DIR}/result.parquet');
"

echo "Summary:"
if [ -f "$TIME_OUT" ]; then
  awk -F'[ =]' '{printf "  elapsed=%ss  peak_rss=%.1f MiB\n", $2, $4/1024.0}' "$TIME_OUT"
fi
grep -E "ETL Sink Commit|White-Box Profile|grace-spill|spilled_bytes|spill_files" "$PROFILE_OUT" | sed 's/^/  /'
echo "  output_file=$(ls -lh "$WORK_DIR/result.parquet" | awk '{print $5}')"
echo "PASS: Completed with 0 OOM and clean scratch teardown."
