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
//! Each submodule exposes `fuzz_once(data)`, which must return normally for every input: a
//! malformed input is expected to produce a typed error, while a panic, hang, or invariant
//! violation is a bug. The `fuzz/` crate at the repository root drives these entry points with
//! coverage-guided fuzzing, and [`smoke`] replays a fixed, seeded set of mutations so ordinary
//! `cargo test` runs exercise the same code without a fuzzing toolchain.

pub mod arrow_ffi;
pub mod goose_file;
pub mod iceberg_parquet;
pub(crate) mod mutate;
pub mod sql;
pub mod variant;
pub mod wire;

pub use mutate::Mutator;
pub use mutate::malformed;
pub use mutate::smoke;
