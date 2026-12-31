// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use goose_io::SimulatedObjectStoreConfig;

/// Start with delays, bandwidth limits and caching disabled. Each case enables its own limits.
pub fn unthrottled() -> SimulatedObjectStoreConfig {
    SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        p99_tail_ms: 0.0,
        p99_prob: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        max_concurrency: 16,
        enable_cache: false,
    }
}
