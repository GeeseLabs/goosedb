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

//! Byte-level fuzz entry points for untrusted decoder and parser boundaries.
//!
//! The `fuzz` feature enables the decoder targets. Each target exposes `fuzz_once(data)`, which
//! must return normally for every input. Malformed input should produce a typed error.
//! A panic, hang, or invariant violation is a bug. The `fuzz/` crate drives these entry points with
//! coverage-guided fuzzing, and [`smoke`] replays a fixed, seeded set of mutations so ordinary
//! `cargo test` runs exercise the same code without a fuzzing toolchain.

#[cfg(feature = "fuzz")]
pub mod arrow_ffi;
mod diff;
#[cfg(feature = "fuzz")]
pub mod goose_file;
#[cfg(feature = "fuzz")]
pub mod iceberg_parquet;
pub(crate) mod mutate;
#[cfg(feature = "fuzz")]
pub mod sql;
#[cfg(feature = "fuzz")]
pub mod variant;
#[cfg(feature = "fuzz")]
pub mod wire;

pub use diff::assert_engine_matches_oracle;
pub use diff::assert_norec_predicate;
pub use diff::assert_optimizer_preserves_semantics;
pub use diff::assert_tlp_partition;
pub use diff::correlated_subquery_edge_queries;
pub use diff::plan_uses_only_live_exec_ops;
pub use diff::run_cross_layer_ssa_fuzz;
pub use diff::run_deterministic_fuzz;
pub use mutate::Coverage;
pub use mutate::Mutator;
pub use mutate::Smoke;
pub use mutate::malformed;
pub use mutate::setting;
pub use mutate::smoke;

/// HTTP parser fixtures shared by control tests and corpus export.
/// The first seven retain their original order for seeded HTTP mutations.
pub fn http_corpus() -> Vec<Vec<u8>> {
    [
        "GET /api/v1/jobs?limit=5&q=%41+b&flag HTTP/1.1\r\nHost: localhost:8080\r\nConnection: close\r\n\r\n",
        "POST /api/v1/jobs HTTP/1.1\r\nHost: [::1]:9000\r\nAuthorization: Bearer t\r\nContent-Length: 11\r\n\r\n{\"sql\":\"1\"}",
        "POST /api/v1/uploads HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\nabc",
        "POST /api/v1/uploads HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n",
        "PUT /a%2Fb%zz HTTP/1.0\r\nOrigin: http://example.com\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
        "DELETE /metrics HTTP/1.1\r\nHost: goose.internal.\r\nExpect: 100-continue\r\nX-Goose-Tenant: t\r\nContent-Length: 2\r\n\r\nok",
        "GET / HTTP/1.1\r\nHost: a\r\n\r\nGET /b HTTP/1.1\r\nHost: b\r\nContent-Length: 1\r\n\r\nx",
        "GET /api/v1/jobs?limit=5&q=%41+b HTTP/1.1\r\nHost: localhost:8080\r\n\r\n",
        "PUT /a%2Fb HTTP/1.0\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
        "DELETE /metrics HTTP/1.1\r\nHost: goose.internal.\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\nok",
    ]
    .iter()
    .map(|request| request.as_bytes().to_vec())
    .collect()
}
