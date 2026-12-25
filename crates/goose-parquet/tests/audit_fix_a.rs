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

use bytes::Bytes;
use goose_parquet::metadata::read_with_scratch;
use goose_parquet::test_utils::MAX_PARQUET_FOOTER_BYTES;

#[test]
fn oversized_footer_never_reaches_the_general_reader() {
    let mut data = b"PAR1".to_vec();
    data.extend_from_slice(&(MAX_PARQUET_FOOTER_BYTES as u32 + 1).to_le_bytes());
    data.extend_from_slice(b"PAR1");
    let reader = Bytes::from(data);
    let error = read_with_scratch(&reader, "oversized", &mut Vec::new(), 8, |offset, tail| {
        tail.copy_from_slice(&reader[offset as usize..]);
        Ok(())
    })
    .unwrap_err();
    assert!(error.to_string().contains("exceeds limit"), "{error}");
}
