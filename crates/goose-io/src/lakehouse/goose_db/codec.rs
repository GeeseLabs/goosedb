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

//! GooseDB engine adapters over `goose-format`: vectorized page encode/decode, stripe/file
//! writers, predicate pushdown, skip-index pruning, FSST evaluation, and `ColumnStats` projection.

pub(crate) mod bitpack;
pub(crate) mod catalog;
pub(crate) mod decode;
pub(crate) mod decode_bytes;
pub(crate) mod decode_sub_column;
pub(crate) mod encode;
pub(crate) mod encode_bytes;
pub(crate) mod encode_scalar;
pub(crate) mod error;
pub(crate) mod file;
pub(crate) mod fsst;
pub(crate) mod int_like;
pub(crate) mod offsets;
pub(crate) mod pfor;
pub(crate) mod pruning;
pub(crate) mod schema;
pub(crate) mod skip_index;
pub(crate) mod stripe;
pub(crate) mod variant;
