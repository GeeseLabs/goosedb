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

//! In-memory single-key [`ObjectStore`] used for byte-backed table opens and tests.

use crate::IoError;
use crate::object_store::ObjectStore;

pub(crate) struct MemoryBytesStore {
    pub(crate) key: String,
    pub(crate) data: bytes::Bytes,
    pub(crate) local_replay: bool,
}

impl ObjectStore for MemoryBytesStore {
    fn supports_local_replay(&self) -> bool {
        self.local_replay
    }

    fn schedules_reads(&self) -> bool {
        true
    }
    fn file_len<'a>(&'a self, key: &'a str) -> crate::BoxFuture<'a, exn::Result<u64, IoError>> {
        let len = if key == self.key {
            Ok(self.data.len() as u64)
        } else {
            Err(exn::Exn::new(IoError::table_not_found(format!(
                "In-memory Parquet key not found: {key}"
            ))))
        };
        Box::pin(async move { len })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> crate::BoxFuture<'a, exn::Result<bytes::Bytes, IoError>> {
        let res = if key != self.key {
            Err(exn::Exn::new(IoError::table_not_found(format!(
                "In-memory Parquet key not found: {key}"
            ))))
        } else {
            let start_usize = usize::try_from(start).unwrap_or(usize::MAX);
            let end_usize = start_usize.saturating_add(len);
            if start_usize > self.data.len() || end_usize > self.data.len() {
                Err(exn::Exn::new(IoError::data_corruption(format!(
                    "In-memory Parquet range {start}..+{len} exceeds size {}",
                    self.data.len()
                ))))
            } else {
                Ok(self.data.slice(start_usize..end_usize))
            }
        };
        Box::pin(async move { res })
    }
}
