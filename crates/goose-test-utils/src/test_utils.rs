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

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;

use crate::TestUtilError;
#[cfg(feature = "fuzz")]
pub use crate::fuzz::mutate::MAX_INPUT_BYTES;
pub use crate::oracle::scalar_ref::civil;
pub use crate::oracle::scalar_ref::compare;
pub use crate::oracle::scalar_ref::days_from_civil;
pub use crate::oracle::scalar_ref::reference_cast;

pub fn scalar_kernel_function(
    func: ScalarFunc,
    values: &[ScalarValue],
    target: &DataType,
) -> exn::Result<Option<ScalarValue>, TestUtilError> {
    crate::oracle::scalar_ref::reference_scalar(func, values, target)
}

pub fn error_matches(pattern: &str, actual: ErrorCode, message: &str) -> bool {
    crate::slt::error_matches(pattern, actual, message)
}
