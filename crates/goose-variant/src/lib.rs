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

//! Self-contained binary `Variant` representation, pure-`std` RFC 8259 JSON
//! parser/serializer, and path navigation.

pub mod builder;
pub mod entry;
pub mod json;
pub mod path;
pub mod value;

pub use builder::VariantBuilder;
pub use entry::Entry;
pub use json::parse_json;
pub use json::parse_json_into;
pub use json::validate_json;
pub use json::validate_json_with_scratch;
pub use json::write_variant_json;
pub use path::PathSegment;
pub use path::VariantPath;
pub use value::ArrayRef;
pub use value::ObjectRef;
pub use value::VariantRef;
pub use value::VariantValue;

/// Exercise size limits without allocating multi-gigabyte values.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_utils {
    use goose_common::IrError;

    use super::VariantRef;

    pub fn checked_payload_len(start: usize, added: usize) -> Result<u32, IrError> {
        super::builder::checked_payload_len(start, added)
    }

    pub fn validate_with_budget(value: VariantRef<'_>, budget: &mut usize) -> Result<(), IrError> {
        value.validate_with_budget(budget)
    }
}
