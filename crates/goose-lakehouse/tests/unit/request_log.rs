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

//! A test store that records every request a reader issues, so tests can assert the exact
//! number of size probes (HEAD), suffix reads and range reads behind an open.

use std::sync::Arc;

use bytes::Bytes;
use goose_io::BoxFuture;
use goose_io::IoError;
use goose_io::ObjectStore;
use parking_lot::Mutex;

/// One request as the store received it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Request {
    /// A size probe for `key`.
    Head(String),
    /// A suffix read of at most `max_bytes` from the end of `key`.
    Suffix(String, usize),
    /// A range read of `len` bytes at `start` in `key`.
    Range(String, u64, usize),
}

impl Request {
    pub(crate) fn key(&self) -> &str {
        match self {
            Request::Head(key) | Request::Suffix(key, _) | Request::Range(key, _, _) => key,
        }
    }
}

/// Wraps another store, or serves fixed objects itself, and records each request in order.
pub(crate) struct RequestLogStore {
    inner: Option<Arc<dyn ObjectStore>>,
    objects: Vec<(String, Bytes)>,
    suffix_reads: bool,
    log: Mutex<Vec<Request>>,
}

impl RequestLogStore {
    /// Forwards every request to `inner`, which serves no suffix reads.
    pub(crate) fn wrapping(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner: Some(inner),
            objects: Vec::new(),
            suffix_reads: false,
            log: Mutex::default(),
        }
    }

    pub(crate) fn requests(&self) -> Vec<Request> {
        self.log.lock().clone()
    }

    fn object(&self, key: &str) -> exn::Result<Bytes, IoError> {
        self.objects
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, bytes)| bytes.clone())
            .ok_or_else(|| exn::Exn::new(IoError::table_not_found(format!("no object {key}"))))
    }
}

impl ObjectStore for RequestLogStore {
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        self.log.lock().push(Request::Head(key.to_owned()));
        Box::pin(async move {
            match &self.inner {
                Some(inner) => inner.file_len(key).await,
                None => Ok(self.object(key)?.len() as u64),
            }
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.log
            .lock()
            .push(Request::Range(key.to_owned(), start, len));
        Box::pin(async move {
            if let Some(inner) = &self.inner {
                return inner.get_range(key, start, len).await;
            }
            let data = self.object(key)?;
            let end = start
                .checked_add(len as u64)
                .filter(|&end| end <= data.len() as u64);
            match end {
                Some(end) => Ok(data.slice(start as usize..end as usize)),
                None => exn::bail!(IoError::transport(format!(
                    "range {start}+{len} is past the end of {key}"
                ))),
            }
        })
    }

    fn try_read_suffix_with_metadata<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(goose_io::ObjectReadMetadata, Bytes)>, IoError>> {
        Box::pin(async move {
            if !self.suffix_reads {
                return Ok(None);
            }
            self.log
                .lock()
                .push(Request::Suffix(key.to_owned(), max_bytes));
            let data = self.object(key)?;
            let start = data.len().saturating_sub(max_bytes);
            Ok(Some((
                goose_io::ObjectReadMetadata {
                    length: data.len() as u64,
                    version: None,
                },
                data.slice(start..),
            )))
        })
    }
}
