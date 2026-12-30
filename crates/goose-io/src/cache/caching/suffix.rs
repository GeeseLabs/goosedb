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

use std::sync::atomic::Ordering;

use bytes::Buf;
use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;

use crate::ByteRange;
use crate::IoError;
use crate::caching::CachingObjectStore;
use crate::object_store::ObjectReadMetadata;

// The suffix can start in the middle of a hot page. Its own record identifies
// the object version and total length from the same response as the bytes.
fn unpack_suffix(mut record: &[u8], max_bytes: usize) -> Option<(ObjectReadMetadata, &[u8])> {
    if record.len() < 16 {
        return None;
    }
    let length = record.get_u64_le();
    let version = Some(record.get_u64_le());
    (record.len() as u64 == length.min(max_bytes as u64))
        .then_some((ObjectReadMetadata { length, version }, record))
}

impl CachingObjectStore {
    async fn cached_suffix(
        &self,
        key: &str,
        cache_key: &[u8],
        max_bytes: usize,
        leased: Option<ObjectReadMetadata>,
        admission_rejected: &mut bool,
    ) -> exn::Result<Option<(ObjectReadMetadata, Bytes)>, IoError> {
        // Only recover an existing tier here. A cold unversioned suffix never
        // creates cache files or repeats the filesystem probe.
        if self.hot.opened.get().is_none()
            && !*self
                .hot
                .persisted
                .get_or_init(async || {
                    tokio::fs::metadata(&self.hot.path)
                        .await
                        .is_ok_and(|meta| meta.is_file())
                })
                .await
        {
            return Ok(None);
        }
        let Some(_cb_permit) = self.circuit_breaker.try_enter() else {
            self.bypasses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        let cache = match self.hot.open().await {
            Ok(cache) => cache,
            Err(error) => {
                self.record_open_failure(&self.hot, &error);
                return Ok(None);
            }
        };
        let record = {
            let _disk = self
                .hot
                .device
                .get()
                .expect("open cache device")
                .acquire_async(max_bytes.min(self.block.min(128 << 10)) as u64)
                .await?;
            match cache.get(cache_key).await {
                Ok(Some(record)) => {
                    self.circuit_breaker.record_success();
                    record
                }
                Ok(None) => {
                    self.circuit_breaker.record_success();
                    return Ok(None);
                }
                Err(error) => {
                    *admission_rejected = error.kind() == cache2::ErrorKind::Overloaded;
                    self.record_cache_error("get suffix", &error);
                    return Ok(None);
                }
            }
        };
        let Some((metadata, bytes)) = unpack_suffix(record.as_ref(), max_bytes) else {
            return Ok(None);
        };
        let current = match leased {
            Some(meta) => Some(meta),
            None => match self.read_origin(0, self.inner.version(key)).await {
                Ok(current) => current.map(|(length, version)| ObjectReadMetadata {
                    length,
                    version: Some(version),
                }),
                Err(error) if error.code == goose_ir::ErrorCode::Transport => None,
                Err(error) => return Err(error),
            },
        };
        Ok((current == Some(metadata)).then(|| (metadata, Bytes::copy_from_slice(bytes))))
    }

    pub(crate) async fn read_suffix(
        &self,
        key: &str,
        max_bytes: usize,
    ) -> exn::Result<Option<(ObjectReadMetadata, Bytes)>, IoError> {
        let namespace = self.inner.authorized_cache_namespace_async(key).await?;
        let (leased, probe) = self.lease_probe(key, namespace.as_deref());
        let identity = probe
            .as_ref()
            .map(|probe| probe.key.identity)
            .unwrap_or_else(|| Self::lease_identity(key, namespace.as_deref()));
        let mut cache_key = Vec::with_capacity(41);
        cache_key.push(b'T');
        cache_key.extend_from_slice(&identity);
        cache_key.extend_from_slice(&(max_bytes as u64).to_le_bytes());

        // After a lease expires or is invalidated in a cold cache, the native
        // suffix request gets fresh metadata and bytes in one round trip. A
        // recovered cache can have a useful record before its first lease.
        let recovered = self
            .hot
            .opened
            .get()
            .is_none_or(|(cache, _)| cache.startup_mode() == cache2::StartupMode::Warm);
        let mut admission_rejected = false;
        if (leased.is_some() || probe.is_none() || recovered)
            && let Some((meta, bytes)) = self
                .cached_suffix(key, &cache_key, max_bytes, leased, &mut admission_rejected)
                .await?
        {
            if let Some(probe) = probe.filter(|_| leased.is_none()) {
                self.publish_lease(probe, meta);
            }
            return Ok(Some((meta, bytes)));
        }
        let Some((meta, bytes)) = self
            .read_after_lookup(
                &self.hot,
                admission_rejected,
                max_bytes as u64,
                self.inner.try_read_suffix_with_metadata(key, max_bytes),
            )
            .await?
        else {
            return Ok(None);
        };
        let len = meta.length.min(max_bytes as u64);
        crate::object_store::validate_range_len(ByteRange::new(0, len as usize), bytes.len())?;
        if let Some(probe) = probe {
            self.publish_lease(probe, meta);
        }
        if let Some(version) = meta
            .version
            .filter(|_| !bytes.is_empty() && bytes.len() <= self.block.min(128 << 10))
            && !self.fills_suspended.load(Ordering::Acquire)
            && let Some(_cb_permit) = self.circuit_breaker.try_enter()
        {
            match self.hot.open().await {
                Ok(cache) => {
                    let _disk = self
                        .hot
                        .device
                        .get()
                        .expect("open cache device")
                        .acquire_async(len)
                        .await?;
                    let mut record = BytesMut::with_capacity(16 + bytes.len());
                    record.put_u64_le(meta.length);
                    record.put_u64_le(version);
                    record.put_slice(&bytes);
                    match cache.put(cache_key, &record) {
                        Ok(_) => self.circuit_breaker.record_success(),
                        Err(err) => self.record_cache_error("put suffix", &err),
                    }
                }
                Err(error) => {
                    self.record_open_failure(&self.hot, &error);
                }
            }
        }
        Ok(Some((meta, bytes)))
    }
}
