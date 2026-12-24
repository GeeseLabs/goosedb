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
cd "$(dirname "$0")"

lake build
if rg -n '\b(sorry|admit|axiom)\b' LeanMemoryProtocol/ Main.lean LeanMemoryProtocol.lean; then
  exit 1
else
  test "$?" = 1
fi

# Every declared theorem must produce an audit line with an allowed dependency list.
audit=$(lake env lean LeanMemoryProtocol/AxiomCheck.lean)
printf '%s\n' "$audit"
diff -u <(awk '/^theorem / {print $2}' LeanMemoryProtocol/*.lean *.lean | sort) \
        <(printf '%s\n' "$audit" | cut -d"'" -f2 | sed 's/.*\.//' | sort)
allowed='(propext|Classical\.choice|Quot\.sound)'
pattern="^'[^']+' (does not depend on any axioms|depends on axioms: \[$allowed(, $allowed)*\])$"
while IFS= read -r line; do
  [[ $line =~ $pattern ]] || exit 1
done <<< "$audit"

check_trace() {
  local file=$1 expected=$2 message=$3 status=0 output
  output=$(lake exe trace-verifier "traces/$file.jsonl" 2>&1) || status=$?
  printf '%s (exit %d) %s\n' "$file" "$status" "$output"
  [[ $status == "$expected" && $output == "$message" ]]
}
check_trace valid 0 'OK: 27 steps, zero leak'
check_trace cluster 0 'OK: 19 steps, zero leak'
check_trace invalid-fifo 1 'step 6: fifo_no_bypass: ticket 3 bypassed head 2'
check_trace invalid-capacity 1 'step 10: spill_inv: writerBytes + activeBytes = 101 > totalBytes = 100'
check_trace surplus 0 'OK: 6 steps, zero leak'
check_trace shuffle-valid 0 'OK: 13 steps, zero leak'
check_trace shuffle-invalid-overflow 1 'step 1: bounded_pools_never_overflow: memUsed = 101 > memLimit = 100'
check_trace shuffle-invalid-oscillation 1 'step 2: dual_watermark_no_oscillation: gate closed at memUsed = 60 > lowWatermark = 45'
check_trace shuffle-invalid-roster 1 'step 1: roster_reachability_and_hybrid_cut: tunnel consumer admitted for local blocks'

# Blank lines do not count as transitions or alter the expected states.
result=$(sed 'G' traces/cluster.jsonl | { printf '  \t\n'; cat; printf ' \n'; } | lake exe trace-verifier -)
[[ $result == 'OK: 19 steps, zero leak' ]]
