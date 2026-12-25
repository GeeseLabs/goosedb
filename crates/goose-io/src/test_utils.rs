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

//! Internal hooks re-exported exclusively under the `test-utils` feature for
//! unit tests in `tests/unit.rs`. Default production builds never compile this
//! module.

use std::collections::HashMap;
use std::future::Future;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use asyncband::semaphore::Semaphore;
use bytes::Bytes;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::IoMorsel;
use goose_vector::MorselBatchCursor;

use crate::IoError;
use crate::ObjectStore;

pub mod adaptive_encoder {}

pub mod arrow_batch {
    pub use crate::arrow_batch::shared_values;
    pub use crate::arrow_batch::to_record_batch;
}

pub mod arrow_ffi {
    pub const ERRNO_EIO: std::ffi::c_int = crate::arrow_ffi::ERRNO_EIO;
    pub mod export {
        pub use crate::arrow_ffi::export::ArrayPrivateData;
        pub use crate::arrow_ffi::export::release_arrow_array;
        pub use crate::arrow_ffi::export::split_arrow_batch;
        pub use crate::arrow_ffi::export::stream_get_next;
    }
}

pub mod arrow_ipc {}

pub mod auth {
    pub struct CachedSigningKeysFixture(crate::auth::CachedSigningKeysFixture);

    impl CachedSigningKeysFixture {
        pub fn new(now: fastant::Instant) -> Self {
            Self(crate::auth::CachedSigningKeysFixture::new(now))
        }

        pub async fn lock_refresh(&self) -> asyncband::mutex::MutexGuard<'_, ()> {
            self.0.lock_refresh().await
        }

        pub async fn key_matches_signing(&self, kid: Option<&str>) -> bool {
            self.0.key_matches_signing(kid).await
        }
    }

    pub fn caller_identity(
        subject: impl Into<String>,
        jwt: impl Into<std::sync::Arc<str>>,
        expires: u64,
    ) -> crate::auth::CallerIdentity {
        crate::auth::CallerIdentity {
            subject: subject.into(),
            jwt: jwt.into(),
            expires,
        }
    }
}

pub mod aws_credentials {
    pub use crate::aws_credentials::chain::Chain;
    pub use crate::aws_credentials::chain::Contexts;
    pub use crate::aws_credentials::chain::Resolver;
    pub use crate::aws_credentials::chain::Source;
    pub use crate::aws_credentials::chain::Target;
    pub use crate::aws_credentials::chain::expiry;

    pub mod sigv4 {
        use std::collections::BTreeMap;

        use reqsign_core::hash::hex_hmac_sha256;
        use reqsign_core::hash::hex_sha256;
        use reqsign_core::hash::hmac_sha256;

        use crate::IoError;
        use crate::aws_credentials::AwsCredentials;
        use crate::aws_credentials::sigv4::SigV4Auth;
        use crate::aws_credentials::sigv4::SigV4Scope;

        /// Region and service that sign requests to `endpoint`.
        pub fn signing_scope(
            endpoint: &str,
            region: Option<&str>,
            service: Option<&str>,
            credential_region: Option<&str>,
        ) -> exn::Result<(String, String), IoError> {
            let scope = SigV4Scope {
                region: region.map(str::to_owned),
                service: service.map(str::to_owned),
            };
            let identity = AwsCredentials {
                access_key_id: "id".into(),
                secret_access_key: "test-value".into(),
                session_token: None,
                region: credential_region.map(str::to_owned),
            };
            let auth = SigV4Auth::with_static(&scope, endpoint, identity)?;
            Ok((auth.region, auth.service))
        }

        /// Checks Signature Version 4 headers as an AWS service does, from the received bytes.
        #[derive(Clone)]
        pub struct SigV4Verifier {
            pub access_key_id: String,
            pub secret_access_key: String,
            pub session_token: Option<String>,
            pub region: String,
            pub service: String,
        }

        impl SigV4Verifier {
            /// Verifies an HTTP/1.1 request, given as its head, an empty line and its body.
            pub fn verify(&self, request: &str) -> Result<(), &'static str> {
                let (head, body) = request.split_once("\r\n\r\n").ok_or("no head")?;
                let mut lines = head.lines();
                let mut start = lines.next().unwrap_or_default().split(' ');
                let method = start.next().unwrap_or_default();
                let target = start.next().ok_or("no target")?;
                let headers: BTreeMap<String, &str> = lines
                    .filter_map(|line| line.split_once(':'))
                    .map(|(name, value)| (name.to_ascii_lowercase(), value.trim()))
                    .collect();
                let header = |name: &str| headers.get(name).copied().unwrap_or_default();

                let digest = hex_sha256(body.as_bytes());
                if header("x-amz-content-sha256") != digest {
                    return Err("content hash");
                }
                if headers.get("x-amz-security-token").copied() != self.session_token.as_deref() {
                    return Err("security token");
                }
                let time = header("x-amz-date");
                let sent = jiff::civil::DateTime::strptime("%Y%m%dT%H%M%SZ", time)
                    .ok()
                    .and_then(|time| jiff::tz::TimeZone::UTC.to_timestamp(time).ok())
                    .ok_or("date")?;
                let now = goose_ir::GlobalContext::global().now_unix_secs();
                if (sent.as_second() - now).abs() > 300 {
                    return Err("clock skew");
                }

                let scope = format!(
                    "{}/{}/{}/aws4_request",
                    &time[..8],
                    self.region,
                    self.service
                );
                let rest = header("authorization")
                    .strip_prefix(&format!(
                        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders=",
                        self.access_key_id
                    ))
                    .ok_or("credential scope")?;
                let (signed, signature) = rest.split_once(", Signature=").ok_or("signature")?;
                let names: Vec<&str> = signed.split(';').collect();
                let required = ["host", "x-amz-content-sha256", "x-amz-date"];
                let token = self.session_token.as_ref().map(|_| "x-amz-security-token");
                if !names.is_sorted() || !required.iter().chain(&token).all(|n| names.contains(n)) {
                    return Err("signed headers");
                }

                let (path, query) = target.split_once('?').unwrap_or((target, ""));
                let mut path_escaped = String::new();
                for byte in path.bytes() {
                    if byte.is_ascii_alphanumeric() || b"-_.~/".contains(&byte) {
                        path_escaped.push(byte as char);
                    } else {
                        path_escaped.push_str(&format!("%{byte:02X}"));
                    }
                }
                let mut pairs: Vec<&str> = query.split('&').filter(|p| !p.is_empty()).collect();
                pairs.sort_unstable();
                let canonical_headers: String = names
                    .iter()
                    .map(|name| format!("{name}:{}\n", header(name)))
                    .collect();
                let canonical = format!(
                    "{method}\n{path_escaped}\n{}\n{canonical_headers}\n{signed}\n{digest}",
                    pairs.join("&")
                );
                let text = format!(
                    "AWS4-HMAC-SHA256\n{time}\n{scope}\n{}",
                    hex_sha256(canonical.as_bytes())
                );
                let mut key = format!("AWS4{}", self.secret_access_key).into_bytes();
                for part in scope.split('/') {
                    key = hmac_sha256(&key, part.as_bytes());
                }
                if hex_hmac_sha256(&key, text.as_bytes()) != signature {
                    return Err("signature");
                }
                Ok(())
            }
        }
    }

    pub mod transport {
        pub use crate::aws_credentials::transport::SavedBody;
        pub use crate::aws_credentials::transport::SigningTransport;
        pub use crate::aws_credentials::transport::WorkloadTransport;
    }
}

pub mod cached_reader {
    pub use crate::cached_reader::*;
}

pub mod caching {
    use super::*;
    use crate::caching::CacheHint;
    use crate::caching::CacheSettings;
    use crate::caching::CachingObjectStore;
    use crate::caching::LocalFileStore;
    use crate::object_store::BoxFuture;
    use crate::object_store::ByteRange;
    use crate::object_store::CoalesceOptions;
    use crate::object_store::ObjectReadMetadata;

    pub const MIN_HOT_DISK_BYTES: u64 = crate::caching::MIN_HOT_DISK_BYTES;
    pub const MAX_HOT_DISK_BYTES: u64 = crate::caching::MAX_HOT_DISK_BYTES;
    pub const MAX_REGION_BYTES: u64 = crate::caching::MAX_REGION_BYTES;
    pub const MAX_CACHE_REGIONS: u64 = crate::caching::MAX_CACHE_REGIONS;
    pub const TARGET_CACHE_REGIONS: u64 = crate::caching::TARGET_CACHE_REGIONS;
    pub const REGIONS_PER_APPEND_SHARD: u64 = crate::caching::REGIONS_PER_APPEND_SHARD;
    pub const FILL_BYTES_PER_SECOND_PER_SHARD: u64 =
        crate::caching::FILL_BYTES_PER_SECOND_PER_SHARD;
    pub const MAX_APPEND_SHARDS: u32 = crate::caching::MAX_APPEND_SHARDS;

    pub use crate::caching::refill::MAX_REFILL_BATCHES;
    pub use crate::caching::refill::ScanRefill;
    pub use crate::caching::replay_internal::REPLAY_SOURCE;
    pub use crate::caching::test_internal::Flight;
    pub use crate::caching::test_internal::Flights;
    pub use crate::caching::test_internal::LazyTier;
    pub use crate::caching::test_internal::Leader;
    pub use crate::caching::test_internal::LeaseKey;
    pub use crate::caching::test_internal::RefillMode;
    pub use crate::caching::test_internal::VersionLease;

    pub mod origins {
        pub use crate::caching::origins::*;
    }

    pub fn configs_for_volume(
        settings: &CacheSettings,
        volume: crate::SpillVolumeSnapshot,
        parallelism: usize,
    ) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), IoError> {
        settings.auto_configs(Some(volume), parallelism)
    }

    pub fn region_bytes(disk_bytes: u64, block: u64) -> u64 {
        crate::caching::region_bytes(disk_bytes, block)
    }

    pub fn is_transient_cache_error(kind: cache2::ErrorKind) -> bool {
        crate::caching::is_transient_cache_error(kind)
    }

    pub fn evict_oldest_half(entries: &mut HashMap<LeaseKey, VersionLease>) {
        crate::caching::evict_oldest_half(entries);
    }

    pub fn file_handle_version(file: &std::fs::File) -> exn::Result<(u64, u64), IoError> {
        crate::caching::file_handle_version(file)
    }

    pub fn regular_file_version(path: &Path) -> Option<(u64, u64)> {
        crate::caching::regular_file_version(path)
    }

    pub fn regular_file_handle_version(file: &std::fs::File) -> Option<(u64, u64)> {
        crate::caching::regular_file_handle_version(file)
    }

    pub trait CacheSettingsTestExt {
        fn for_container(limit: Option<usize>) -> Self;
        fn configs(&self) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), IoError>;
        fn configs_for(
            &self,
            parallelism: usize,
        ) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), IoError>;
        fn config(
            &self,
            read_wait: Duration,
            parallelism: usize,
        ) -> exn::Result<cache2::CacheConfig, IoError>;
        fn config_with_region(
            &self,
            read_wait: Duration,
            parallelism: usize,
            region: u64,
        ) -> exn::Result<cache2::CacheConfig, IoError>;
    }

    impl CacheSettingsTestExt for CacheSettings {
        fn for_container(limit: Option<usize>) -> Self {
            Self::for_container(limit)
        }
        fn configs(&self) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), IoError> {
            self.configs()
        }
        fn configs_for(
            &self,
            parallelism: usize,
        ) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), IoError> {
            self.configs_for(parallelism)
        }
        fn config(
            &self,
            read_wait: Duration,
            parallelism: usize,
        ) -> exn::Result<cache2::CacheConfig, IoError> {
            self.config(read_wait, parallelism)
        }
        fn config_with_region(
            &self,
            read_wait: Duration,
            parallelism: usize,
            region: u64,
        ) -> exn::Result<cache2::CacheConfig, IoError> {
            self.config_with_region(read_wait, parallelism, region)
        }
    }

    pub trait CachingObjectStoreTestExt: Sized {
        fn open_configured(
            dir: &Path,
            settings: &CacheSettings,
            configs: (cache2::CacheConfig, cache2::CacheConfig),
            inner: Arc<dyn ObjectStore>,
        ) -> exn::Result<Self, IoError>;
        fn lease_key(key: &str, namespace: Option<&str>) -> LeaseKey;
        fn read<'a>(
            &'a self,
            obj_key: &'a str,
            ranges: &'a [ByteRange],
            opts: CoalesceOptions,
            hint: CacheHint,
            pinned: Option<ObjectReadMetadata>,
        ) -> impl Future<Output = exn::Result<Vec<Bytes>, IoError>> + Send + 'a;
        fn read_cached<'a>(
            &'a self,
            obj_key: &'a str,
            ranges: &'a [ByteRange],
            opts: CoalesceOptions,
            hint: CacheHint,
            pinned: Option<ObjectReadMetadata>,
            refill: RefillMode,
        ) -> impl Future<Output = exn::Result<Vec<Bytes>, IoError>> + Send + 'a;
        fn block_keys<'a>(
            &'a self,
            obj_key: &'a str,
            namespace: Option<&'a str>,
            version: u64,
            hint: CacheHint,
        ) -> Box<dyn Fn(u32) -> Vec<u8> + 'a>;
        fn flights_ref(&self) -> &Arc<Flights>;
        fn hot_ref(&self) -> &Arc<LazyTier>;
        fn scan_ref(&self) -> &Arc<LazyTier>;
        fn bypasses_ref(&self) -> &Arc<AtomicU64>;
        fn refill_ref(&self) -> &Arc<ScanRefill>;
    }

    impl CachingObjectStoreTestExt for CachingObjectStore {
        fn open_configured(
            dir: &Path,
            settings: &CacheSettings,
            configs: (cache2::CacheConfig, cache2::CacheConfig),
            inner: Arc<dyn ObjectStore>,
        ) -> exn::Result<Self, IoError> {
            Self::open_configured(dir, settings, configs, inner)
        }
        fn lease_key(key: &str, namespace: Option<&str>) -> LeaseKey {
            Self::lease_key(key, namespace)
        }
        fn read<'a>(
            &'a self,
            obj_key: &'a str,
            ranges: &'a [ByteRange],
            opts: CoalesceOptions,
            hint: CacheHint,
            pinned: Option<ObjectReadMetadata>,
        ) -> impl Future<Output = exn::Result<Vec<Bytes>, IoError>> + Send + 'a {
            self.read(obj_key, ranges, opts, hint, pinned)
        }
        fn read_cached<'a>(
            &'a self,
            obj_key: &'a str,
            ranges: &'a [ByteRange],
            opts: CoalesceOptions,
            hint: CacheHint,
            pinned: Option<ObjectReadMetadata>,
            refill: RefillMode,
        ) -> impl Future<Output = exn::Result<Vec<Bytes>, IoError>> + Send + 'a {
            self.read_cached(obj_key, ranges, opts, hint, pinned, refill)
        }
        fn block_keys<'a>(
            &'a self,
            obj_key: &'a str,
            namespace: Option<&'a str>,
            version: u64,
            hint: CacheHint,
        ) -> Box<dyn Fn(u32) -> Vec<u8> + 'a> {
            Box::new(self.block_keys(obj_key, namespace, version, hint))
        }
        fn flights_ref(&self) -> &Arc<Flights> {
            &self.flights
        }
        fn hot_ref(&self) -> &Arc<LazyTier> {
            &self.hot
        }
        fn scan_ref(&self) -> &Arc<LazyTier> {
            &self.scan
        }
        fn bypasses_ref(&self) -> &Arc<AtomicU64> {
            &self.bypasses
        }
        fn refill_ref(&self) -> &Arc<ScanRefill> {
            &self.refill
        }
    }

    pub trait LocalFileStoreTestExt {
        fn version<'a>(
            &'a self,
            key: &'a str,
        ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>>;
        fn metrics_ref(&self) -> &crate::ObjectStoreMetrics;
    }

    impl LocalFileStoreTestExt for LocalFileStore {
        fn version<'a>(
            &'a self,
            key: &'a str,
        ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
            <Self as ObjectStore>::version(self, key)
        }
        fn metrics_ref(&self) -> &crate::ObjectStoreMetrics {
            &self.metrics
        }
    }
}

pub mod credentials {
    use super::*;
    use crate::aws_credentials::chain::Resolver;
    use crate::credentials::ScopedGrant;
    use crate::credentials::StorageCredentials;

    pub fn grant_fingerprint(grant: &ScopedGrant) -> u64 {
        crate::credentials::grant_fingerprint(grant)
    }

    pub trait ScopedGrantTestExt {
        fn endpoint_policy(&self) -> crate::HttpUrlPolicy;
    }

    impl ScopedGrantTestExt for ScopedGrant {
        fn endpoint_policy(&self) -> crate::HttpUrlPolicy {
            self.endpoint_policy()
        }
    }

    pub type EnclosingGrant<'a> =
        exn::Result<Option<std::borrow::Cow<'a, (ScopedGrant, Option<i64>)>>, IoError>;

    pub trait StorageCredentialsTestExt: Sized {
        fn aws_workload(&self) -> Option<&Arc<Resolver>>;
        fn with_aws_workload(self, resolver: Arc<Resolver>) -> exn::Result<Self, IoError>;
        fn lookup_enclosing(&self, location: &str) -> EnclosingGrant<'_>;
        fn lookup_enclosing_async<'a>(
            &'a self,
            location: &'a str,
        ) -> impl Future<Output = EnclosingGrant<'a>> + Send + 'a;
    }

    impl StorageCredentialsTestExt for StorageCredentials {
        fn aws_workload(&self) -> Option<&Arc<Resolver>> {
            self.aws_workload()
        }
        fn with_aws_workload(self, resolver: Arc<Resolver>) -> exn::Result<Self, IoError> {
            self.with_aws_workload(resolver)
        }
        fn lookup_enclosing(&self, location: &str) -> EnclosingGrant<'_> {
            self.lookup_enclosing(location)
        }
        fn lookup_enclosing_async<'a>(
            &'a self,
            location: &'a str,
        ) -> impl Future<Output = EnclosingGrant<'a>> + Send + 'a {
            self.lookup_enclosing_async(location)
        }
    }
}

pub mod delegation {
    use super::*;
    pub use crate::delegation::secure_url;

    pub trait MountSpecTestExt {
        fn set_delegated_auth(&mut self, mode: Option<crate::mounts::AuthMode>);
        fn delegated_token<'a>(
            &'a self,
            identity: &'a crate::auth::CallerIdentity,
        ) -> impl Future<Output = exn::Result<String, IoError>> + Send + 'a;
    }

    impl MountSpecTestExt for crate::mounts::MountSpec {
        fn set_delegated_auth(&mut self, mode: Option<crate::mounts::AuthMode>) {
            self.delegated_auth = mode;
        }
        fn delegated_token<'a>(
            &'a self,
            identity: &'a crate::auth::CallerIdentity,
        ) -> impl Future<Output = exn::Result<String, IoError>> + Send + 'a {
            crate::mounts::MountSpec::delegated_token(self, identity)
        }
    }
}

pub mod glob_hive {
    pub const HIVE_DEFAULT_PARTITION: &str = crate::glob_hive::HIVE_DEFAULT_PARTITION;

    pub fn contains_glob_for(location: &str, windows_paths: bool) -> bool {
        crate::glob_hive::contains_glob_for(location, windows_paths)
    }

    pub fn split_local_glob_root_for(pattern: &str, windows_paths: bool) -> (String, String) {
        crate::glob_hive::split_local_glob_root_for(pattern, windows_paths)
    }

    pub fn extract_relative_dir_segments_for<'a>(
        uri: &'a str,
        scan_root: Option<&str>,
        windows_paths: bool,
    ) -> Vec<&'a str> {
        crate::glob_hive::extract_relative_dir_segments_for(uri, scan_root, windows_paths)
    }
}

pub mod global {
    use super::*;
    pub use crate::global::IoGlobalContext;
    pub use crate::global::IoRuntime;
    pub use crate::global::MAX_UNCERTAIN_PUBLISHES;
    pub use crate::global::UNCERTAIN_PUBLISH_HANDOFF_TTL;
    pub use crate::global::UncertainPublishes;
    pub use crate::global::is_io_runtime_thread;

    pub fn io_worker_count(host: &goose_ir::GlobalContext) -> usize {
        crate::global::io_worker_count(host)
    }

    pub trait IoGlobalContextTestExt {
        fn runtime(&self) -> Arc<IoRuntime>;
        fn retain_uncertain_uploads<'a>(&self, keys: impl IntoIterator<Item = &'a str>);
        fn take_uncertain_uploads(&self, prefix: &str) -> bool;
        fn uncertain_publishes_ref(&self) -> &parking_lot::Mutex<UncertainPublishes>;
        fn io_semaphore_ref(&self) -> &Arc<Semaphore>;
        fn read<'a, T: Send + 'a>(
            &'a self,
            store: &'a dyn ObjectStore,
            bytes: u64,
            f: impl Future<Output = exn::Result<T, IoError>> + Send + 'a,
        ) -> impl Future<Output = exn::Result<T, IoError>> + Send + 'a;
    }

    impl IoGlobalContextTestExt for IoGlobalContext {
        fn runtime(&self) -> Arc<IoRuntime> {
            self.runtime()
        }
        fn retain_uncertain_uploads<'a>(&self, keys: impl IntoIterator<Item = &'a str>) {
            self.retain_uncertain_uploads(keys);
        }
        fn take_uncertain_uploads(&self, prefix: &str) -> bool {
            self.take_uncertain_uploads(prefix)
        }
        fn uncertain_publishes_ref(&self) -> &parking_lot::Mutex<UncertainPublishes> {
            &self.uncertain_publishes
        }
        fn io_semaphore_ref(&self) -> &Arc<Semaphore> {
            &self.io_semaphore
        }
        fn read<'a, T: Send + 'a>(
            &'a self,
            store: &'a dyn ObjectStore,
            bytes: u64,
            f: impl Future<Output = exn::Result<T, IoError>> + Send + 'a,
        ) -> impl Future<Output = exn::Result<T, IoError>> + Send + 'a {
            self.read(store, bytes, f)
        }
    }
}

pub mod goose_db {
    use super::*;
    pub use crate::goose_db::write::GooseFragment;

    pub trait GooseFileTestExt {
        fn remote_tail_range(len: u64) -> (u64, usize);
    }

    impl GooseFileTestExt for crate::goose_db::GooseFile {
        fn remote_tail_range(len: u64) -> (u64, usize) {
            crate::goose_db::GooseFile::remote_tail_range(len)
        }
    }

    pub trait GooseTableSourceTestExt {
        fn load_shared_v2_col_metas(
            &self,
            shared: &crate::goose_db::scan::SharedStripeMeta,
            col_indices: &[usize],
            columns: &[goose_format::stripe::ColumnChunkMeta],
            schema: &Schema,
            prefetch_data: bool,
            prefetched: Option<&HashMap<usize, crate::pread::ColumnChunkSlice>>,
        ) -> exn::Result<Vec<(usize, Arc<crate::goose_db::scan::SharedColMeta>)>, IoError>;
        fn sorted_stripe_bounds(
            &self,
            orig_col: usize,
        ) -> Option<&crate::goose_db::scan::SortedStripeBounds>;
        fn total_stripes(&self) -> usize;
        fn stripe_at(
            &self,
            global_idx: usize,
        ) -> exn::Result<goose_format::catalog::StripeView<'_>, IoError>;
        fn hub_planned_bytes(morsel: &IoMorsel) -> Option<u64>;
        fn morsel_filter_feedback(
            morsel: &IoMorsel,
        ) -> Option<Arc<crate::table_source::AdaptiveFilterFeedback>>;
    }

    impl GooseTableSourceTestExt for crate::goose_db::GooseTableSource {
        fn load_shared_v2_col_metas(
            &self,
            shared: &crate::goose_db::scan::SharedStripeMeta,
            col_indices: &[usize],
            columns: &[goose_format::stripe::ColumnChunkMeta],
            schema: &Schema,
            prefetch_data: bool,
            prefetched: Option<&HashMap<usize, crate::pread::ColumnChunkSlice>>,
        ) -> exn::Result<Vec<(usize, Arc<crate::goose_db::scan::SharedColMeta>)>, IoError> {
            self.load_shared_v2_col_metas(
                shared,
                col_indices,
                columns,
                schema,
                prefetch_data,
                prefetched,
            )
        }
        fn sorted_stripe_bounds(
            &self,
            orig_col: usize,
        ) -> Option<&crate::goose_db::scan::SortedStripeBounds> {
            crate::goose_db::GooseTableSource::sorted_stripe_bounds(self, orig_col)
        }
        fn total_stripes(&self) -> usize {
            crate::goose_db::GooseTableSource::total_stripes(self)
        }
        fn stripe_at(
            &self,
            global_idx: usize,
        ) -> exn::Result<goose_format::catalog::StripeView<'_>, IoError> {
            crate::goose_db::GooseTableSource::stripe_at(self, global_idx)
        }
        fn hub_planned_bytes(morsel: &IoMorsel) -> Option<u64> {
            Self::hub_planned_bytes(morsel)
        }
        fn morsel_filter_feedback(
            morsel: &IoMorsel,
        ) -> Option<Arc<crate::table_source::AdaptiveFilterFeedback>> {
            Self::morsel_filter_feedback(morsel)
        }
    }

    pub trait ParquetMorselTestExt {
        fn projected_range_bytes(bytes: u64, total_rows: usize, start: usize, rows: usize) -> u64;
    }

    impl ParquetMorselTestExt for crate::ParquetMorsel {
        fn projected_range_bytes(bytes: u64, total_rows: usize, start: usize, rows: usize) -> u64 {
            Self::projected_range_bytes(bytes, total_rows, start, rows)
        }
    }

    pub mod scan {
        pub use crate::goose_db::scan::GooseMorsel;
        pub use crate::goose_db::scan::SharedColMeta;
        pub use crate::goose_db::scan::SharedStripeMeta;
        pub use crate::goose_db::scan::prefetch::check_coalesce_whole_col;
        pub use crate::goose_db::scan::prefetch::slice_coalesced_paged_col;
        pub use crate::goose_db::scan::with_goose_delete_positions;
        pub mod coalesce {
            pub use crate::goose_db::scan::coalesce::CoalescePolicy;
            pub use crate::goose_db::scan::coalesce::CoalescedReadPlan;
        }
        pub mod cursor {
            pub use crate::goose_db::scan::cursor::aggregate::WIDE_DECIMAL_RADIX;
        }
        pub mod packed_exec {
            pub use crate::goose_db::scan::packed_exec::stripe_always_true_by_predicates;
        }
        pub mod table_source {
            pub use super::super::GooseTableSourceTestExt;
            pub use super::super::ParquetMorselTestExt;
            pub use crate::goose_db::scan::GooseMorsel;
        }
    }
}

pub mod http_client {
    use super::*;

    pub fn validate_http_url(url: &str) -> exn::Result<reqwest::Url, IoError> {
        crate::http_client::validate_http_url(url)
    }

    pub async fn catalog_request(
        method: &str,
        url: &str,
        body: Option<&[u8]>,
        headers: &[(&str, &str)],
        timeout: Option<Duration>,
        policy: crate::HttpUrlPolicy,
        retry: bool,
    ) -> exn::Result<crate::http_client::HttpResponse, IoError> {
        crate::http_client::catalog_request(method, url, body, headers, timeout, policy, retry)
            .await
    }
}

pub mod iceberg {
    use super::*;

    /// Writes a self-contained Iceberg v2 table at `table_dir` containing `list`, `struct`, and
    /// `map` columns (matching external PyIceberg metadata & Parquet field-ID layout) for
    /// `REGISTER TABLE` + `DESCRIBE` + `SELECT` end-to-end tests.
    pub fn write_nested_iceberg_table_fixture(table_dir: &Path) -> exn::Result<(), IoError> {
        use arrow_array::Int32Array;
        use arrow_array::Int64Array;
        use arrow_array::ListArray;
        use arrow_array::MapArray;
        use arrow_array::RecordBatch;
        use arrow_array::StringArray;
        use arrow_array::StructArray;
        use arrow_buffer::NullBuffer;
        use arrow_buffer::OffsetBuffer;
        use arrow_schema::DataType as ArrowDataType;
        use arrow_schema::Field as ArrowField;
        use arrow_schema::Fields as ArrowFields;
        use arrow_schema::Schema as ArrowSchema;
        use parquet::arrow::ArrowWriter;

        use crate::iceberg::manifest::DataFileEntry;
        use crate::iceberg::manifest::ManifestEntry;
        use crate::iceberg::manifest::ManifestListEntry;
        use crate::iceberg::manifest::write_manifest_file_with_version;
        use crate::iceberg::manifest::write_manifest_list_with_meta;
        use crate::iceberg::metadata::IcebergField;
        use crate::iceberg::metadata::IcebergSchema;
        use crate::iceberg::metadata::path_to_file_uri;

        let data_dir = table_dir.join("data");
        let meta_dir = table_dir.join("metadata");
        std::fs::create_dir_all(&data_dir).map_err(|e| IoError::internal(e.to_string()))?;
        std::fs::create_dir_all(&meta_dir).map_err(|e| IoError::internal(e.to_string()))?;

        let with_id = |field: ArrowField, id: i32| {
            field.with_metadata(HashMap::from([(
                "PARQUET:field_id".to_owned(),
                id.to_string(),
            )]))
        };

        let id_field = with_id(ArrowField::new("id", ArrowDataType::Int64, true), 1);
        let tags_elem = Arc::new(with_id(
            ArrowField::new("element", ArrowDataType::Int32, true),
            3,
        ));
        let tags_field = with_id(
            ArrowField::new("tags", ArrowDataType::List(Arc::clone(&tags_elem)), true),
            2,
        );
        let profile_fields = ArrowFields::from(vec![
            with_id(ArrowField::new("name", ArrowDataType::Utf8, true), 5),
            with_id(ArrowField::new("score", ArrowDataType::Int32, true), 6),
        ]);
        let profile_field = with_id(
            ArrowField::new(
                "profile",
                ArrowDataType::Struct(profile_fields.clone()),
                true,
            ),
            4,
        );
        let map_entries_fields = ArrowFields::from(vec![
            with_id(ArrowField::new("key", ArrowDataType::Utf8, false), 8),
            with_id(ArrowField::new("value", ArrowDataType::Int32, true), 9),
        ]);
        let map_entries = Arc::new(ArrowField::new(
            "entries",
            ArrowDataType::Struct(map_entries_fields.clone()),
            false,
        ));
        let attrs_field = with_id(
            ArrowField::new(
                "attrs",
                ArrowDataType::Map(Arc::clone(&map_entries), false),
                true,
            ),
            7,
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            id_field,
            tags_field,
            profile_field,
            attrs_field,
        ]));

        let id_col = Arc::new(Int64Array::from(vec![Some(1), Some(2)]));
        let tags_col = Arc::new(ListArray::new(
            tags_elem,
            OffsetBuffer::new(vec![0i32, 2, 2].into()),
            Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            None,
        ));
        let profile_col = Arc::new(StructArray::new(
            profile_fields,
            vec![
                Arc::new(StringArray::from(vec![Some("alice"), None])),
                Arc::new(Int32Array::from(vec![Some(42), None])),
            ],
            Some(NullBuffer::from(vec![true, false])),
        ));
        let map_entries_array = StructArray::new(
            map_entries_fields,
            vec![
                Arc::new(StringArray::from(vec!["k1", "k2"])),
                Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
            ],
            None,
        );
        let attrs_col = Arc::new(MapArray::new(
            map_entries,
            OffsetBuffer::new(vec![0i32, 2, 2].into()),
            map_entries_array,
            None,
            false,
        ));

        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![id_col, tags_col, profile_col, attrs_col],
        )
        .map_err(|e| IoError::internal(e.to_string()))?;

        let data_path = data_dir.join("00000-nested.parquet");
        let file =
            std::fs::File::create(&data_path).map_err(|e| IoError::internal(e.to_string()))?;
        let mut writer = ArrowWriter::try_new(file, arrow_schema, None)
            .map_err(|e| IoError::internal(e.to_string()))?;
        writer
            .write(&batch)
            .map_err(|e| IoError::internal(e.to_string()))?;
        writer
            .close()
            .map_err(|e| IoError::internal(e.to_string()))?;
        let file_size = std::fs::metadata(&data_path)
            .map_err(|e| IoError::internal(e.to_string()))?
            .len() as i64;

        let table_uri = path_to_file_uri(table_dir)?;
        let data_uri = path_to_file_uri(&data_path)?;
        let manifest_path = meta_dir.join("manifest-1.avro");
        let manifest_uri = path_to_file_uri(&manifest_path)?;
        let ml_path = meta_dir.join("snap-1.avro");
        let ml_uri = path_to_file_uri(&ml_path)?;

        let ice_schema = IcebergSchema {
            schema_type: "struct".to_owned(),
            schema_id: 0,
            fields: vec![
                IcebergField {
                    id: 1,
                    name: "id".to_owned(),
                    required: false,
                    field_type: serde_json::json!("long"),
                    doc: None,
                    initial_default: None,
                    write_default: None,
                },
                IcebergField {
                    id: 2,
                    name: "tags".to_owned(),
                    required: false,
                    field_type: serde_json::json!({
                        "type": "list",
                        "element-id": 3,
                        "element": "int",
                        "element-required": false,
                    }),
                    doc: None,
                    initial_default: None,
                    write_default: None,
                },
                IcebergField {
                    id: 4,
                    name: "profile".to_owned(),
                    required: false,
                    field_type: serde_json::json!({
                        "type": "struct",
                        "fields": [
                            {"id": 5, "name": "name", "required": false, "type": "string"},
                            {"id": 6, "name": "score", "required": false, "type": "int"},
                        ],
                    }),
                    doc: None,
                    initial_default: None,
                    write_default: None,
                },
                IcebergField {
                    id: 7,
                    name: "attrs".to_owned(),
                    required: false,
                    field_type: serde_json::json!({
                        "type": "map",
                        "key-id": 8,
                        "key": "string",
                        "value-id": 9,
                        "value": "int",
                        "value-required": false,
                    }),
                    doc: None,
                    initial_default: None,
                    write_default: None,
                },
            ],
            identifier_field_ids: Vec::new(),
        };

        let entry = ManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: data_uri,
                file_format: "PARQUET".to_owned(),
                record_count: 2,
                file_size_in_bytes: file_size,
                partition: HashMap::new(),
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                split_offsets: Vec::new(),
                equality_ids: Vec::new(),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        };
        write_manifest_file_with_version(&manifest_path, &ice_schema, None, &[entry], 2)?;
        let manifest_len = std::fs::metadata(&manifest_path)
            .map_err(|e| IoError::internal(e.to_string()))?
            .len() as i64;
        let ml_entry = ManifestListEntry {
            manifest_path: manifest_uri,
            manifest_length: manifest_len,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files_count: 1,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: Some(2),
            existing_rows_count: Some(0),
            deleted_rows_count: 0,
            partitions: Some(Vec::new()),
            first_row_id: None,
        };
        write_manifest_list_with_meta(&ml_path, &[ml_entry], 2, 1, None, 1)?;

        let meta_json = serde_json::json!({
            "format-version": 2,
            "table-uuid": "11111111-2222-4333-8444-555555555555",
            "location": table_uri,
            "last-sequence-number": 1,
            "last-updated-ms": 1700000000000_i64,
            "last-column-id": 9,
            "current-schema-id": 0,
            "schemas": [ice_schema],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "current-snapshot-id": 1,
            "refs": {"main": {"snapshot-id": 1, "type": "branch"}},
            "snapshots": [{
                "snapshot-id": 1,
                "sequence-number": 1,
                "timestamp-ms": 1700000000000_i64,
                "manifest-list": ml_uri,
                "summary": {"operation": "append"},
                "schema-id": 0,
            }],
            "snapshot-log": [{"timestamp-ms": 1700000000000_i64, "snapshot-id": 1}],
            "metadata-log": [],
        });
        let meta_bytes =
            serde_json::to_vec_pretty(&meta_json).map_err(|e| IoError::internal(e.to_string()))?;
        std::fs::write(meta_dir.join("v1.metadata.json"), meta_bytes)
            .map_err(|e| IoError::internal(e.to_string()))?;
        Ok(())
    }

    pub mod compact {}

    pub mod manifest {
        use super::*;
        use crate::iceberg::manifest::ManifestEntry;
        use crate::iceberg::manifest::ManifestListEntry;

        pub fn check_manifest_entry_count(
            key: &str,
            manifest: &ManifestListEntry,
            entries: &[ManifestEntry],
        ) -> exn::Result<(), IoError> {
            crate::iceberg::manifest::check_manifest_entry_count(key, manifest, entries)
        }

        pub fn parse_manifest_file_bytes(
            bytes: &[u8],
            label: &str,
        ) -> exn::Result<Vec<ManifestEntry>, IoError> {
            crate::iceberg::manifest::parse_manifest_file_bytes(bytes, label)
        }

        pub fn parse_manifest_file_bytes_with_schemas(
            bytes: &[u8],
            label: &str,
            historical_schemas: &[crate::iceberg::metadata::IcebergSchema],
        ) -> exn::Result<Vec<ManifestEntry>, IoError> {
            crate::iceberg::manifest::parse_manifest_file_bytes_with_schemas(
                bytes,
                label,
                historical_schemas,
            )
        }

        pub fn encode_timestamp_nanos_partition_value(
            utc: bool,
            value: &goose_ir::ScalarValue,
        ) -> Option<goose_iceberg_spec::manifest::raw::RawPartitionValue> {
            crate::iceberg::manifest::encode_stored_partition_value(
                crate::iceberg::stored_type::StoredType::TimestampNanos { utc },
                value,
            )
        }

        pub fn parse_manifest_list_bytes(
            bytes: &[u8],
            label: &str,
        ) -> exn::Result<Vec<ManifestListEntry>, IoError> {
            crate::iceberg::manifest::parse_manifest_list_bytes(bytes, label)
        }

        pub fn resolve_file_row_ids(
            entries: &mut [ManifestEntry],
            content: i32,
            cursor: Option<i64>,
        ) -> exn::Result<(), IoError> {
            crate::iceberg::manifest::resolve_file_row_ids(entries, content, cursor)
        }

        pub fn read_snapshot_manifest_at(
            store: Option<&Arc<dyn ObjectStore>>,
            key: &str,
            manifest: &ManifestListEntry,
            expected_bytes: Option<usize>,
        ) -> exn::Result<Vec<ManifestEntry>, IoError> {
            crate::iceberg::manifest::read_snapshot_manifest_at(
                store,
                key,
                manifest,
                expected_bytes,
            )
        }
    }

    pub mod metadata {
        use super::*;

        pub fn child_mapping_key(parent: i32, name: &str) -> String {
            crate::iceberg::metadata::child_mapping_key(parent, name)
        }

        pub trait IcebergTableMetadataTestExt {
            fn last_partition_id(&self) -> exn::Result<i32, IoError>;
        }

        impl IcebergTableMetadataTestExt for crate::iceberg::metadata::IcebergTableMetadata {
            fn last_partition_id(&self) -> exn::Result<i32, IoError> {
                self.last_partition_id()
            }
        }
    }

    pub mod partition {
        use goose_ir::ScalarValue;

        pub use crate::iceberg::partition::MICROS_PER_DAY;
        pub use crate::iceberg::partition::transform_value;

        pub fn partition_hash(value: &ScalarValue) -> Option<u32> {
            crate::iceberg::partition::partition_hash(value)
        }
    }

    pub mod reader {
        use super::*;
        pub use crate::iceberg::manifest::DataFileEntry;
        pub use crate::iceberg::manifest::ManifestEntry;
        use crate::iceberg::manifest::ManifestListEntry;
        pub use crate::iceberg::metadata::IcebergField;
        use crate::iceberg::metadata::IcebergSchema;
        use crate::iceberg::metadata::IcebergSnapshot;
        use crate::iceberg::metadata::IcebergTableMetadata;
        use crate::iceberg::metadata::PartitionSpec;
        pub use crate::iceberg::reader::IcebergAdaptedMorsel;
        pub use crate::iceberg::reader::evolution::FileColumnSource;
        pub use crate::iceberg::reader::goose_file::IcebergGooseMorsel;
        pub use crate::iceberg::reader::test_internal::FileOrigin;
        pub use crate::iceberg::reader::test_internal::ParsedManifest;
        pub use crate::iceberg::reader::test_internal::TrackedFile;

        pub fn pos_delete_applies(delete: &TrackedFile, data: &TrackedFile) -> bool {
            crate::iceberg::reader::pos_delete_applies(delete, data)
        }

        pub fn eq_delete_applies(
            delete: &TrackedFile,
            data: &TrackedFile,
            partition_specs: &HashMap<i32, PartitionSpec>,
        ) -> bool {
            crate::iceberg::reader::eq_delete_applies(delete, data, partition_specs)
        }

        pub mod deletes {
            pub use crate::iceberg::reader::deletes::BoundEqualityDelete;
            pub use crate::iceberg::reader::deletes::EqKeyValue;
            pub use crate::iceberg::reader::deletes::EqualityDeleteSet;
            pub use crate::iceberg::reader::deletes::ROW_KEY_READS;
            pub use crate::iceberg::reader::deletes::bind_equality_deletes;
            pub use crate::iceberg::reader::deletes::partition_bucket_key;
        }

        pub mod evolution {
            pub use crate::iceberg::reader::evolution::FileColumnSource;
            pub use crate::iceberg::reader::evolution::absent_column_source;
        }

        pub mod partition {
            pub use crate::iceberg::reader::partition::PartitionPruner;
            pub use crate::iceberg::reader::partition::source_bounds;
            pub use crate::iceberg::reader::partition::truncate_upper;
        }

        pub trait IcebergAdaptedMorselTestExt {
            fn eq_deletes_ref(&self) -> &Arc<Vec<deletes::BoundEqualityDelete>>;
            fn eq_deletes_mut(&mut self) -> &mut Arc<Vec<deletes::BoundEqualityDelete>>;
        }

        impl IcebergAdaptedMorselTestExt for IcebergAdaptedMorsel {
            fn eq_deletes_ref(&self) -> &Arc<Vec<deletes::BoundEqualityDelete>> {
                &self.eq_deletes
            }
            fn eq_deletes_mut(&mut self) -> &mut Arc<Vec<deletes::BoundEqualityDelete>> {
                &mut self.eq_deletes
            }
        }

        pub trait IcebergTableSourceTestExt: Sized {
            fn from_stage_scan(
                name: &str,
                schema: Schema,
                scan: crate::stage_scan::IcebergStageScan,
                credentials: crate::credentials::StorageCredentials,
            ) -> exn::Result<Self, IoError>;
            fn open_local_metadata(
                name: String,
                table_dir: PathBuf,
                metadata: IcebergTableMetadata,
                snapshot_id: Option<i64>,
            ) -> exn::Result<Self, IoError>;
            fn load_manifest_cached(
                &self,
                manifest_idx: usize,
            ) -> exn::Result<Arc<ParsedManifest>, IoError>;
            fn build_parsed_manifest(
                &self,
                manifest_idx: usize,
                entries: Vec<ManifestEntry>,
            ) -> exn::Result<Arc<ParsedManifest>, IoError>;
            fn can_prune_manifest(
                &self,
                manifest: &ManifestListEntry,
                zone_filters: &[Expr],
            ) -> bool;
            fn manifest_column_stats<'a>(
                &self,
                index: usize,
                files: impl Iterator<Item = &'a DataFileEntry>,
            ) -> Option<goose_ir::ColumnStatistics>;
            fn loaded_manifest_count(&self) -> usize;
            fn loaded_delete_file_count(&self) -> usize;
            fn cached_footer_count(&self) -> usize;
            fn parquet_footer_reads(&self) -> usize;
            fn partition_specs_ref(&self) -> &HashMap<i32, PartitionSpec>;
            fn partition_specs_mut(&mut self) -> &mut HashMap<i32, PartitionSpec>;
            fn manifest_list_ref(&self) -> &[ManifestListEntry];
            fn manifest_list_mut(&mut self) -> &mut Vec<ManifestListEntry>;
            fn data_manifest_indices_ref(&self) -> &[usize];
            fn delete_manifest_indices_ref(&self) -> &[usize];
            fn delete_manifest_indices_mut(&mut self) -> &mut Vec<usize>;
            fn active_snapshot_summary_ref(&self) -> &HashMap<String, String>;
            fn active_snapshot_summary_mut(&mut self) -> &mut HashMap<String, String>;
            fn all_data_files_ref(&self) -> &parking_lot::RwLock<Option<Vec<DataFileEntry>>>;
            fn metadata_location_ref(&self) -> Option<&str>;
            fn ice_fields_ref(&self) -> &[IcebergField];
            fn ice_fields_mut(&mut self) -> &mut Vec<IcebergField>;
            fn manifest_cache_ref(
                &self,
            ) -> &parking_lot::RwLock<HashMap<usize, Arc<ParsedManifest>>>;
            fn snapshots_ref(&self) -> &[IcebergSnapshot];
            fn snapshots_mut(&mut self) -> &mut Vec<IcebergSnapshot>;
            fn all_schemas_ref(&self) -> &[IcebergSchema];
            fn all_schemas_mut(&mut self) -> &mut Vec<IcebergSchema>;
            fn table_dir_ref(&self) -> &PathBuf;
            fn table_location_ref(&self) -> &str;
            fn schema_ref(&self) -> &Schema;
        }

        impl IcebergTableSourceTestExt for crate::iceberg::reader::IcebergTableSource {
            fn from_stage_scan(
                name: &str,
                schema: Schema,
                scan: crate::stage_scan::IcebergStageScan,
                credentials: crate::credentials::StorageCredentials,
            ) -> exn::Result<Self, IoError> {
                Self::from_stage_scan(name, schema, scan, credentials)
            }
            fn open_local_metadata(
                name: String,
                table_dir: PathBuf,
                metadata: IcebergTableMetadata,
                snapshot_id: Option<i64>,
            ) -> exn::Result<Self, IoError> {
                Self::open_local_metadata(name, table_dir, metadata, snapshot_id)
            }
            fn load_manifest_cached(
                &self,
                manifest_idx: usize,
            ) -> exn::Result<Arc<ParsedManifest>, IoError> {
                self.load_manifest_cached(manifest_idx)
            }
            fn build_parsed_manifest(
                &self,
                manifest_idx: usize,
                entries: Vec<ManifestEntry>,
            ) -> exn::Result<Arc<ParsedManifest>, IoError> {
                self.build_parsed_manifest(manifest_idx, entries)
            }
            fn can_prune_manifest(
                &self,
                manifest: &ManifestListEntry,
                zone_filters: &[Expr],
            ) -> bool {
                self.can_prune_manifest(manifest, zone_filters)
            }
            fn manifest_column_stats<'a>(
                &self,
                index: usize,
                files: impl Iterator<Item = &'a DataFileEntry>,
            ) -> Option<goose_ir::ColumnStatistics> {
                self.manifest_column_stats(index, files)
            }
            fn loaded_manifest_count(&self) -> usize {
                self.loaded_manifest_count()
            }
            fn loaded_delete_file_count(&self) -> usize {
                self.loaded_delete_file_count()
            }
            fn cached_footer_count(&self) -> usize {
                self.cached_footer_count()
            }
            fn parquet_footer_reads(&self) -> usize {
                self.parquet_footer_reads()
            }
            fn partition_specs_ref(&self) -> &HashMap<i32, PartitionSpec> {
                &self.partition_specs
            }
            fn partition_specs_mut(&mut self) -> &mut HashMap<i32, PartitionSpec> {
                &mut self.partition_specs
            }
            fn manifest_list_ref(&self) -> &[ManifestListEntry] {
                &self.manifest_list
            }
            fn manifest_list_mut(&mut self) -> &mut Vec<ManifestListEntry> {
                &mut self.manifest_list
            }
            fn data_manifest_indices_ref(&self) -> &[usize] {
                &self.data_manifest_indices
            }
            fn delete_manifest_indices_ref(&self) -> &[usize] {
                &self.delete_manifest_indices
            }
            fn delete_manifest_indices_mut(&mut self) -> &mut Vec<usize> {
                &mut self.delete_manifest_indices
            }
            fn active_snapshot_summary_ref(&self) -> &HashMap<String, String> {
                &self.active_snapshot_summary
            }
            fn active_snapshot_summary_mut(&mut self) -> &mut HashMap<String, String> {
                &mut self.active_snapshot_summary
            }
            fn all_data_files_ref(&self) -> &parking_lot::RwLock<Option<Vec<DataFileEntry>>> {
                &self.all_data_files
            }
            fn metadata_location_ref(&self) -> Option<&str> {
                self.metadata_location.as_deref()
            }
            fn ice_fields_ref(&self) -> &[IcebergField] {
                &self.ice_fields
            }
            fn ice_fields_mut(&mut self) -> &mut Vec<IcebergField> {
                &mut self.ice_fields
            }
            fn manifest_cache_ref(
                &self,
            ) -> &parking_lot::RwLock<HashMap<usize, Arc<ParsedManifest>>> {
                &self.manifest_cache
            }
            fn snapshots_ref(&self) -> &[IcebergSnapshot] {
                &self.snapshots
            }
            fn snapshots_mut(&mut self) -> &mut Vec<IcebergSnapshot> {
                &mut self.snapshots
            }
            fn all_schemas_ref(&self) -> &[IcebergSchema] {
                &self.all_schemas
            }
            fn all_schemas_mut(&mut self) -> &mut Vec<IcebergSchema> {
                &mut self.all_schemas
            }
            fn table_dir_ref(&self) -> &PathBuf {
                &self.table_dir
            }
            fn table_location_ref(&self) -> &str {
                &self.table_location
            }
            fn schema_ref(&self) -> &Schema {
                &self.schema
            }
        }
    }

    pub mod rest_client {
        use super::*;

        pub fn derive_table_prefix(location: &str) -> Option<String> {
            crate::iceberg::rest_client::derive_table_prefix(location)
        }

        pub fn normalize_metadata_location(location: &str) -> exn::Result<String, IoError> {
            crate::iceberg::rest_client::normalize_metadata_location(location)
        }

        pub trait RestCatalogClientTestExt {
            fn resolve_bearer_token<'a>(
                &'a self,
                failed_token: Option<&'a str>,
            ) -> impl Future<Output = exn::Result<(Option<String>, bool), IoError>> + Send + 'a;
        }

        impl RestCatalogClientTestExt for crate::iceberg::rest_client::IcebergRestClient {
            fn resolve_bearer_token<'a>(
                &'a self,
                failed_token: Option<&'a str>,
            ) -> impl Future<Output = exn::Result<(Option<String>, bool), IoError>> + Send + 'a
            {
                self.resolve_bearer_token(failed_token)
            }
        }
    }

    pub mod writer {
        use super::*;
        pub use crate::iceberg::writer::IcebergCommitMode;
        pub use crate::iceberg::writer::IcebergStagedFile;
        pub use crate::iceberg::writer::ParquetFooterStats;
        pub use crate::iceberg::writer::publish::CommitArtifacts;
        pub use crate::iceberg::writer::publish::load_existing_metadata_version;
        pub use crate::iceberg::writer::publish::move_file;
        pub use crate::iceberg::writer::publish::write_metadata_and_hint;
        pub use crate::iceberg::writer::snapshot::compute_partition_summaries;

        pub fn allocate_snapshot_id_with(
            metadata: Option<&crate::iceberg::metadata::IcebergTableMetadata>,
            retry_id: Option<i64>,
            next_id: impl FnMut() -> exn::Result<i64, IoError>,
        ) -> exn::Result<i64, IoError> {
            crate::iceberg::writer::allocate_snapshot_id_with(metadata, retry_id, next_id)
        }

        pub trait ParquetFooterStatsTestExt {
            fn record_count_ref(&self) -> i64;
            fn lower_bounds_ref(&self) -> &HashMap<i32, Vec<u8>>;
            fn upper_bounds_ref(&self) -> &HashMap<i32, Vec<u8>>;
            fn null_value_counts_ref(&self) -> &HashMap<i32, i64>;
        }

        impl ParquetFooterStatsTestExt for ParquetFooterStats {
            fn record_count_ref(&self) -> i64 {
                self.record_count
            }
            fn lower_bounds_ref(&self) -> &HashMap<i32, Vec<u8>> {
                &self.lower_bounds
            }
            fn upper_bounds_ref(&self) -> &HashMap<i32, Vec<u8>> {
                &self.upper_bounds
            }
            fn null_value_counts_ref(&self) -> &HashMap<i32, i64> {
                &self.null_value_counts
            }
        }

        pub mod prepare {
            pub use crate::iceberg::writer::prepare::new_empty_metadata;
        }
        pub mod schema {
            pub use crate::iceberg::writer::schema::build_partition_spec;
            pub use crate::iceberg::writer::schema::evolve_overwrite_partition_spec;
            pub use crate::iceberg::writer::schema::iceberg_schema_for_write;
            pub use crate::iceberg::writer::schema::resolve_iceberg_write_layout_location;
        }
        pub mod stats {
            pub use crate::iceberg::writer::stats::compute_data_file_stats;
            pub use crate::iceberg::writer::stats::goose_file_stats;
            pub use crate::iceberg::writer::stats::validate_precomputed_footer_stats;
        }
    }
}

pub mod io_channel {
    pub use crate::io_channel::IoReceiver;
    pub use crate::io_channel::IoSender;
    pub use crate::io_channel::PollAsyncSlot;
    pub use crate::io_channel::bounded_io_channel;
}

pub mod io_scheduler {
    use super::*;

    pub async fn acquire_wire(
        limiter: &Arc<goose_vector::io_scheduler::WeightedIoLimiter>,
        slots: &Arc<Semaphore>,
        tenant: &goose_ir::TenantTag,
        estimate: u64,
        inherited: Option<&crate::io_scheduler::AdmittedRead>,
        limits: &[Option<Arc<goose_vector::ReadLimiter>>; 2],
    ) -> crate::io_scheduler::ObjectIoPermit {
        crate::io_scheduler::acquire_wire(limiter, slots, tenant, estimate, inherited, limits).await
    }

    pub trait ObjectIoPermitTestExt {
        fn transferred(&mut self, bytes: u64);
    }

    impl ObjectIoPermitTestExt for crate::io_scheduler::ObjectIoPermit {
        fn transferred(&mut self, bytes: u64) {
            self.transferred(bytes);
        }
    }
}

pub mod local_io {
    pub use crate::local_io::AdmittedFile;
    pub use crate::local_io::Device;
    pub use crate::local_io::read_dir;
    pub use crate::local_io::sibling_temp_path;
    pub use crate::local_io::sync_file;
    pub use crate::local_io::sync_parent_dir;
}

pub mod local_scan {
    pub use crate::local_scan::LocalUringDriver;
}

pub mod location {
    pub use crate::location::dataset::parquet_member;
}

pub mod object_store {
    pub use goose_parquet::metadata::PARQUET_FOOTER_PREFETCH_BYTES;

    use super::*;
    use crate::object_store::ByteRange;
    use crate::object_store::CoalesceOptions;
    pub use crate::object_store::sim::AsyncTokenBucket;
    pub use crate::object_store::span_internal::CoalescedSpan;
    pub use crate::object_store::test_internal::JoinAllResults;

    pub mod meta_pipeline {
        pub use crate::object_store::meta_pipeline::run_staged_interleaved_pipeline;
    }

    pub mod wire_reads {}

    pub fn spawn_io<F>(future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        crate::object_store::spawn_io(future)
    }

    pub fn plan_coalesced_spans(
        ranges: &[ByteRange],
        opts: CoalesceOptions,
    ) -> exn::Result<(Vec<CoalescedSpan>, u64, u64), IoError> {
        crate::object_store::plan_coalesced_spans(ranges, opts)
    }

    pub fn split_span_stripes(
        span_start: u64,
        span_end: u64,
        stripe_size_bytes: usize,
    ) -> Vec<(u64, usize)> {
        crate::object_store::split_span_stripes(span_start, span_end, stripe_size_bytes)
    }

    pub async fn query_read<T>(
        budget: &goose_vector::ScanByteBudget,
        deadline: goose_vector::QueryDeadline,
        f: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        crate::object_store::query_read(budget, deadline, f).await
    }

    pub fn load_parquet_metadata_and_tail_with_len(
        store: &Arc<dyn ObjectStore>,
        key: &str,
        footer_only: bool,
        listed_len: Option<u64>,
    ) -> exn::Result<
        (
            u64,
            Arc<parquet::file::metadata::ParquetMetaData>,
            Bytes,
            Bytes,
        ),
        IoError,
    > {
        crate::object_store::load_parquet_metadata_and_tail_with_len(
            store,
            key,
            footer_only,
            listed_len,
        )
    }

    pub trait ObjectStoreMetricsTestExt {
        fn hedge_cooldown_until_ms_ref(&self) -> &AtomicU64;
        fn record_timed_get(&self, bytes: usize, started: fastant::Instant);
    }

    impl ObjectStoreMetricsTestExt for crate::ObjectStoreMetrics {
        fn hedge_cooldown_until_ms_ref(&self) -> &AtomicU64 {
            &self.hedge_cooldown_until_ms
        }
        fn record_timed_get(&self, bytes: usize, started: fastant::Instant) {
            self.record_timed_get(bytes, started);
        }
    }
}

pub mod opendal_store {
    use super::*;
    pub use crate::opendal_store::map_opendal_error;

    pub fn service_detail(text: &str) -> String {
        crate::opendal_store::service_detail(text)
    }

    pub fn finish_version_hash(
        content_len: u64,
        etag: Option<&str>,
        version: Option<&str>,
        mtime: Option<&str>,
    ) -> Option<u64> {
        crate::opendal_store::finish_version_hash(content_len, etag, version, mtime)
    }

    pub fn gcs_config(
        bucket: &str,
        grant: Option<&crate::credentials::ScopedGrant>,
        policy: crate::HttpUrlPolicy,
    ) -> exn::Result<opendal::services::GcsConfig, IoError> {
        crate::opendal_store::gcs_config(bucket, grant, policy)
    }

    pub trait OpenDalObjectStoreTestExt {
        fn credentials_ref(&self) -> &crate::credentials::StorageCredentials;
        fn metrics_ref(&self) -> &crate::ObjectStoreMetrics;
        fn http_direct_head<'a>(
            &'a self,
            url: &'a str,
        ) -> impl Future<Output = exn::Result<(u64, Option<u64>), IoError>> + Send + 'a;
        fn write_if_match<'a>(
            &'a self,
            key: &'a str,
            etag: &'a str,
            data: Vec<u8>,
        ) -> impl Future<Output = exn::Result<(), IoError>> + Send + 'a;
        fn read_if_match<'a>(
            &'a self,
            key: &'a str,
            etag: &'a str,
        ) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + 'a;
        fn write_buffer<'a>(
            &'a self,
            key: &'a str,
            bytes: opendal::Buffer,
        ) -> impl Future<Output = exn::Result<(), IoError>> + Send + 'a;
    }

    impl OpenDalObjectStoreTestExt for crate::opendal_store::OpenDalObjectStore {
        fn credentials_ref(&self) -> &crate::credentials::StorageCredentials {
            &self.credentials
        }
        fn metrics_ref(&self) -> &crate::ObjectStoreMetrics {
            &self.metrics
        }
        fn http_direct_head<'a>(
            &'a self,
            url: &'a str,
        ) -> impl Future<Output = exn::Result<(u64, Option<u64>), IoError>> + Send + 'a {
            self.http_direct_head(url)
        }
        fn write_if_match<'a>(
            &'a self,
            key: &'a str,
            etag: &'a str,
            data: Vec<u8>,
        ) -> impl Future<Output = exn::Result<(), IoError>> + Send + 'a {
            self.write_if_match(key, etag, data)
        }
        fn read_if_match<'a>(
            &'a self,
            key: &'a str,
            etag: &'a str,
        ) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + 'a {
            self.read_if_match(key, etag)
        }
        fn write_buffer<'a>(
            &'a self,
            key: &'a str,
            bytes: opendal::Buffer,
        ) -> impl Future<Output = exn::Result<(), IoError>> + Send + 'a {
            self.write_buffer(key, bytes)
        }
    }

    pub mod transport {
        pub use crate::opendal_store::transport::Interrupted;
        pub use crate::opendal_store::transport::deadline_expired;
        pub use crate::opendal_store::transport::retry_after;
        pub use crate::opendal_store::transport::write_failure;
    }

    pub mod uri {
        pub use crate::opendal_store::uri::ParsedLocation;
        pub use crate::opendal_store::uri::ParsedScheme;
        pub use crate::opendal_store::uri::parse_location;
        pub use crate::opendal_store::uri::split_fs_root_and_rel;
        pub use crate::opendal_store::uri::strip_windows_file_uri_leading_slash;
    }
}

pub mod parquet_reader {
    use super::*;
    use crate::parquet_reader::CachedParquetFile;
    use crate::parquet_reader::ParquetTableSource;
    pub use crate::parquet_reader::test_internal::ColumnEstimates;
    pub use crate::parquet_reader::test_internal::LazyParquetFile;

    pub fn with_delete_positions(morsel: &IoMorsel, positions: &[u64]) -> IoMorsel {
        let (inner, pages) = crate::parquet_reader::indexed_morsel_parts(morsel).unwrap();
        let mut inner = inner.clone();
        inner.delete_positions = Some(Arc::new(positions.iter().copied().collect()));
        crate::parquet_reader::indexed_morsel(inner, pages.cloned())
    }

    pub fn open_scan_cursor(
        morsel: &IoMorsel,
        prefetched: Option<HashMap<usize, crate::pread::ColumnChunkSlice>>,
        ring: Option<Arc<parking_lot::Mutex<crate::uring::PooledUring>>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        crate::parquet_reader::open_scan_cursor(
            morsel,
            prefetched,
            ring,
            batch_size,
            max_window_bytes,
        )
    }

    pub fn synthetic_parquet_table_source(cached: CachedParquetFile) -> ParquetTableSource {
        crate::parquet_reader::synthetic_parquet_table_source(cached)
    }

    pub trait CachedParquetFileTestExt {
        fn file_schema_ref(&self) -> &Schema;
        fn col_rg_stats_ref(&self) -> &Arc<[OnceLock<Vec<Option<crate::stats::ColumnStats>>>]>;
        fn index_cache_ref(&self) -> &page_index::PageIndexCache;
        fn tail_bytes_mut(&mut self) -> &mut Option<Bytes>;
        fn plan_pages(
            &self,
            rg_idx: usize,
            projection: &[usize],
            predicates: &[(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
            store: Option<&Arc<dyn ObjectStore>>,
            coalesce: crate::object_store::CoalesceOptions,
            probe: Option<&mut page_index::PageIndexProbeState>,
        ) -> exn::Result<Option<Arc<page_index::PageScanPlan>>, IoError>;
    }

    impl CachedParquetFileTestExt for CachedParquetFile {
        fn file_schema_ref(&self) -> &Schema {
            &self.file_schema
        }
        fn col_rg_stats_ref(&self) -> &Arc<[OnceLock<Vec<Option<crate::stats::ColumnStats>>>]> {
            &self.col_rg_stats
        }
        fn index_cache_ref(&self) -> &page_index::PageIndexCache {
            &self.index_cache
        }
        fn tail_bytes_mut(&mut self) -> &mut Option<Bytes> {
            &mut self.tail_bytes
        }
        fn plan_pages(
            &self,
            rg_idx: usize,
            projection: &[usize],
            predicates: &[(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
            store: Option<&Arc<dyn ObjectStore>>,
            coalesce: crate::object_store::CoalesceOptions,
            probe: Option<&mut page_index::PageIndexProbeState>,
        ) -> exn::Result<Option<Arc<page_index::PageScanPlan>>, IoError> {
            self.plan_pages(rg_idx, projection, predicates, store, coalesce, probe)
        }
    }

    pub trait ParquetTableSourceTestExt: Sized {
        fn from_stage_scan(
            name: &str,
            scan: crate::stage_scan::ParquetStageScan,
            footer_blobs: &[Bytes],
            credentials: crate::credentials::StorageCredentials,
        ) -> exn::Result<Arc<Self>, IoError>;
        fn open_expanded(
            name: impl Into<String>,
            expanded: &[crate::glob_hive::ExpandedFile],
            listed_sizes: &HashMap<String, u64>,
            store: Option<Arc<dyn ObjectStore>>,
            opts: crate::prefetch::ObjectStoreScanOptions,
            credentials: crate::credentials::StorageCredentials,
            hive_partitioning: bool,
        ) -> exn::Result<Self, IoError>;
        fn partition_tests(
            &self,
            filters: &[Expr],
            runtime: &[crate::runtime_filter::RuntimeFilter],
        ) -> Vec<(usize, goose_parquet::filter::ColumnPredicate)>;
        fn lazy_files_ref(&self) -> &[LazyParquetFile];
        fn lazy_files_mut(&mut self) -> &mut Vec<LazyParquetFile>;
        fn files_ref(&self) -> &[CachedParquetFile];
        fn files_mut(&mut self) -> &mut Vec<CachedParquetFile>;
        fn total_rows_ref(&self) -> goose_ir::stats::Estimate<u64>;
        fn object_store_ref(&self) -> Option<&Arc<dyn ObjectStore>>;
        fn object_store_mut(&mut self) -> &mut Option<Arc<dyn ObjectStore>>;
        fn object_store_opts_ref(&self) -> &crate::prefetch::ObjectStoreScanOptions;
        fn object_store_opts_mut(&mut self) -> &mut crate::prefetch::ObjectStoreScanOptions;
    }

    impl ParquetTableSourceTestExt for ParquetTableSource {
        fn from_stage_scan(
            name: &str,
            scan: crate::stage_scan::ParquetStageScan,
            footer_blobs: &[Bytes],
            credentials: crate::credentials::StorageCredentials,
        ) -> exn::Result<Arc<Self>, IoError> {
            Self::from_stage_scan(name, scan, footer_blobs, credentials)
        }
        fn open_expanded(
            name: impl Into<String>,
            expanded: &[crate::glob_hive::ExpandedFile],
            listed_sizes: &HashMap<String, u64>,
            store: Option<Arc<dyn ObjectStore>>,
            opts: crate::prefetch::ObjectStoreScanOptions,
            credentials: crate::credentials::StorageCredentials,
            hive_partitioning: bool,
        ) -> exn::Result<Self, IoError> {
            Self::open_expanded(
                name,
                expanded,
                listed_sizes,
                store,
                opts,
                credentials,
                hive_partitioning,
            )
        }
        fn partition_tests(
            &self,
            filters: &[Expr],
            runtime: &[crate::runtime_filter::RuntimeFilter],
        ) -> Vec<(usize, goose_parquet::filter::ColumnPredicate)> {
            self.partition_tests(filters, runtime)
        }
        fn lazy_files_ref(&self) -> &[LazyParquetFile] {
            &self.lazy_files
        }
        fn lazy_files_mut(&mut self) -> &mut Vec<LazyParquetFile> {
            &mut self.lazy_files
        }
        fn files_ref(&self) -> &[CachedParquetFile] {
            &self.files
        }
        fn files_mut(&mut self) -> &mut Vec<CachedParquetFile> {
            &mut self.files
        }
        fn total_rows_ref(&self) -> goose_ir::stats::Estimate<u64> {
            self.total_rows
        }
        fn object_store_ref(&self) -> Option<&Arc<dyn ObjectStore>> {
            self.object_store.as_ref()
        }
        fn object_store_mut(&mut self) -> &mut Option<Arc<dyn ObjectStore>> {
            &mut self.object_store
        }
        fn object_store_opts_ref(&self) -> &crate::prefetch::ObjectStoreScanOptions {
            &self.object_store_opts
        }
        fn object_store_opts_mut(&mut self) -> &mut crate::prefetch::ObjectStoreScanOptions {
            &mut self.object_store_opts
        }
    }

    pub mod bloom {
        pub use goose_parquet::pruning::bloom::ADAPTIVE_BAILOUT_PROBES;

        pub use crate::parquet_reader::bloom::BloomProbeState;
        pub use crate::parquet_reader::bloom::excludes;
    }

    pub mod metadata {
        pub use crate::parquet_reader::metadata::ByteDomain;
        pub use crate::parquet_reader::metadata::build_cached_parquet_file;
        pub use crate::parquet_reader::metadata::load_remote_files;
        pub use crate::parquet_reader::metadata::load_single_parquet_file;
        pub use crate::parquet_reader::metadata::read_local_parquet_metadata_with_prefetch;
    }

    pub mod morsel {
        pub use crate::parquet_reader::morsel::dictionary_first_range;
        pub use crate::parquet_reader::morsel::plan_local_morsel_prefetch;
    }

    pub mod page_index {
        pub use crate::parquet_reader::page_index::PageIndexCache;
        pub use crate::parquet_reader::page_index::PageIndexProbeState;
        pub use crate::parquet_reader::page_index::PageScanPlan;
    }
}

pub mod parquet_variant {
    pub use crate::parquet_variant::test_internal::ArrowScanCache;
    pub mod iceberg_evolution {
        pub use crate::parquet_variant::iceberg_evolution::Child;
        pub use crate::parquet_variant::iceberg_evolution::Layout;
    }
}

pub mod pread {
    use super::*;
    pub use crate::pread::test_internal::FdPool;
    pub use crate::pread::test_internal::FileIdentity;

    pub fn classify_pread_io_error(context: &str, err: std::io::Error) -> IoError {
        crate::pread::classify_pread_io_error(context, err)
    }

    pub trait PreadFileTestExt: Sized {
        fn open_with_pool(
            path: &Path,
            pool: Arc<parking_lot::Mutex<FdPool>>,
        ) -> exn::Result<Self, IoError>;
        fn version(&self) -> exn::Result<(u64, u64), IoError>;
        fn buffered_handle(&self) -> std::io::Result<Arc<std::fs::File>>;
        #[cfg(target_os = "linux")]
        fn direct_file(&self) -> Result<Arc<std::fs::File>, crate::pread::DirectOpenError>;
        #[cfg(target_os = "linux")]
        fn buffered_file(&self) -> std::io::Result<Arc<std::fs::File>>;
        fn read_bytes_at(&self, start: u64, len: usize) -> exn::Result<Bytes, IoError>;
        #[cfg(target_os = "linux")]
        fn file_id(&self) -> (u64, u64);
        #[cfg(target_os = "linux")]
        fn device(&self) -> &crate::local_io::Device;
    }

    impl PreadFileTestExt for crate::pread::PreadFile {
        fn open_with_pool(
            path: &Path,
            pool: Arc<parking_lot::Mutex<FdPool>>,
        ) -> exn::Result<Self, IoError> {
            Self::open_with_pool(path, pool)
        }
        fn version(&self) -> exn::Result<(u64, u64), IoError> {
            self.version()
        }
        fn buffered_handle(&self) -> std::io::Result<Arc<std::fs::File>> {
            self.buffered_handle()
        }
        #[cfg(target_os = "linux")]
        fn direct_file(&self) -> Result<Arc<std::fs::File>, crate::pread::DirectOpenError> {
            self.direct_file()
        }
        #[cfg(target_os = "linux")]
        fn buffered_file(&self) -> std::io::Result<Arc<std::fs::File>> {
            self.buffered_file()
        }
        fn read_bytes_at(&self, start: u64, len: usize) -> exn::Result<Bytes, IoError> {
            self.read_bytes_at(start, len)
        }
        #[cfg(target_os = "linux")]
        fn file_id(&self) -> (u64, u64) {
            self.file_id()
        }
        #[cfg(target_os = "linux")]
        fn device(&self) -> &crate::local_io::Device {
            self.device()
        }
    }
}

pub mod prefetch {
    use super::*;
    use crate::prefetch::MorselPrefetchHub;
    use crate::prefetch::ObjectStoreScanOptions;
    use crate::prefetch::PrefetchMorselTicket;
    use crate::prefetch::RgPrefetchPlan;
    pub use crate::prefetch::test_internal::MorselPrefetchHubInner;
    pub use crate::prefetch::test_internal::SpeculativePlan;

    pub trait MorselPrefetchHubTestExt {
        fn inner_ref(&self) -> &Arc<MorselPrefetchHubInner>;
        fn new_deferred(
            store: Arc<dyn ObjectStore>,
            opts: ObjectStoreScanOptions,
            plans: Vec<RgPrefetchPlan>,
        ) -> Arc<Self>;
        fn with_global_io_sem(
            store: Arc<dyn ObjectStore>,
            opts: ObjectStoreScanOptions,
            plans: Vec<RgPrefetchPlan>,
            global_io_sem: Arc<Semaphore>,
        ) -> Arc<Self>;
        fn arm(&self);
        fn plan_speculation(
            &self,
            order: Vec<usize>,
            skip: HashMap<usize, goose_vector::SplitSkipCheck>,
        );
    }

    impl MorselPrefetchHubTestExt for MorselPrefetchHub {
        fn inner_ref(&self) -> &Arc<MorselPrefetchHubInner> {
            &self.inner
        }
        fn new_deferred(
            store: Arc<dyn ObjectStore>,
            opts: ObjectStoreScanOptions,
            plans: Vec<RgPrefetchPlan>,
        ) -> Arc<Self> {
            Self::new_deferred(store, opts, plans)
        }
        fn with_global_io_sem(
            store: Arc<dyn ObjectStore>,
            opts: ObjectStoreScanOptions,
            plans: Vec<RgPrefetchPlan>,
            global_io_sem: Arc<Semaphore>,
        ) -> Arc<Self> {
            Self::with_global_io_sem(store, opts, plans, global_io_sem)
        }
        fn arm(&self) {
            self.arm();
        }
        fn plan_speculation(
            &self,
            order: Vec<usize>,
            skip: HashMap<usize, goose_vector::SplitSkipCheck>,
        ) {
            self.plan_speculation(order, skip);
        }
    }

    pub type PrefetchedColumnSlices = Option<Arc<HashMap<usize, crate::pread::ColumnChunkSlice>>>;

    pub trait PrefetchMorselTicketTestExt {
        fn hub_ref(&self) -> &Arc<MorselPrefetchHub>;
        fn arm(&self);
        fn plan_speculation(
            &self,
            order: Vec<usize>,
            skip: HashMap<usize, goose_vector::SplitSkipCheck>,
        );
        fn planned_bytes(&self) -> u64;
        fn waiting_for_io(&self) -> bool;
        fn poll_chunks(
            &self,
        ) -> exn::Result<crate::io_channel::PollAsyncSlot<PrefetchedColumnSlices>, IoError>;
        fn try_get_chunks(&self) -> exn::Result<PrefetchedColumnSlices, IoError>;
    }

    impl PrefetchMorselTicketTestExt for PrefetchMorselTicket {
        fn hub_ref(&self) -> &Arc<MorselPrefetchHub> {
            &self.hub
        }
        fn arm(&self) {
            self.arm();
        }
        fn plan_speculation(
            &self,
            order: Vec<usize>,
            skip: HashMap<usize, goose_vector::SplitSkipCheck>,
        ) {
            self.plan_speculation(order, skip);
        }
        fn planned_bytes(&self) -> u64 {
            self.planned_bytes()
        }
        fn waiting_for_io(&self) -> bool {
            self.waiting_for_io()
        }
        fn poll_chunks(
            &self,
        ) -> exn::Result<crate::io_channel::PollAsyncSlot<PrefetchedColumnSlices>, IoError>
        {
            self.poll_chunks()
        }
        fn try_get_chunks(&self) -> exn::Result<PrefetchedColumnSlices, IoError> {
            self.try_get_chunks()
        }
    }
}

pub mod range_source {}

pub mod secrets {
    use super::*;

    pub trait SecretSpecTestExt {
        fn name_ref(&self) -> &str;
        fn option(&self, key: &str) -> Option<&str>;
        fn optional_aws_identity(
            &self,
        ) -> exn::Result<Option<crate::aws_credentials::AwsCredentials>, IoError>;
        fn aws_workload_chain(&self) -> Option<&crate::aws_credentials::chain::Chain>;
    }

    impl SecretSpecTestExt for crate::secrets::SecretSpec {
        fn name_ref(&self) -> &str {
            &self.name
        }
        fn option(&self, key: &str) -> Option<&str> {
            self.option(key)
        }
        fn optional_aws_identity(
            &self,
        ) -> exn::Result<Option<crate::aws_credentials::AwsCredentials>, IoError> {
            self.optional_aws_identity()
        }
        fn aws_workload_chain(&self) -> Option<&crate::aws_credentials::chain::Chain> {
            self.aws_workload_chain()
        }
    }
}

pub mod shuffle_store {
    use super::*;

    pub fn is_s3_express_uri(uri: &str) -> bool {
        crate::shuffle_store::is_s3_express_uri(uri)
    }

    pub trait OpenDalShuffleStoreTestExt: Sized {
        fn with_cancellation(self, cancelled: Option<Arc<AtomicBool>>) -> Self;
        fn hedge_permit(&self, reads: u64) -> Option<asyncband::semaphore::SemaphorePermit<'_>>;
    }

    impl OpenDalShuffleStoreTestExt for crate::shuffle_store::OpenDalShuffleStore {
        fn with_cancellation(self, cancelled: Option<Arc<AtomicBool>>) -> Self {
            self.with_cancellation(cancelled)
        }
        fn hedge_permit(&self, reads: u64) -> Option<asyncband::semaphore::SemaphorePermit<'_>> {
            self.hedge_permit(reads)
        }
    }
}

pub mod sink {
    use super::*;
    pub const GOOSE_STRIPE_ENCODE_COPIES: usize = crate::sink::GOOSE_STRIPE_ENCODE_COPIES;
    pub use crate::sink::test_internal::GooseMemory;
    pub use crate::sink::test_internal::IcebergLayoutKey;
    pub use crate::sink::test_internal::RetainedOutput;

    pub mod lock {
        pub use crate::sink::lock::lock_sink_target;
    }

    pub fn shared_iceberg_write_layout(
        key: Option<IcebergLayoutKey>,
        resolve: impl FnOnce() -> exn::Result<
            (
                Arc<crate::iceberg::metadata::IcebergSchema>,
                crate::iceberg::metadata::IcebergDataFormat,
            ),
            IoError,
        >,
    ) -> exn::Result<
        (
            Arc<crate::iceberg::metadata::IcebergSchema>,
            crate::iceberg::metadata::IcebergDataFormat,
        ),
        IoError,
    > {
        crate::sink::shared_iceberg_write_layout(key, resolve)
    }

    pub trait SinkConfigTestExt {
        fn goose_write_options(&self) -> crate::goose_db::GooseWriteOptions;
    }

    impl SinkConfigTestExt for crate::sink::SinkConfig {
        fn goose_write_options(&self) -> crate::goose_db::GooseWriteOptions {
            self.goose_write_options()
        }
    }

    pub trait DriverSinkWriterTestExt {
        fn set_memory_reservations(&mut self, reservations: goose_vector::SinkMemoryReservations);
    }

    impl DriverSinkWriterTestExt for crate::sink::DriverSinkWriter {
        fn set_memory_reservations(&mut self, reservations: goose_vector::SinkMemoryReservations) {
            self.set_memory_reservations(reservations);
        }
    }
}

pub mod spill {
    pub const SPILL_DIR_PREFIX: &str = crate::spill::SPILL_DIR_PREFIX;
}

pub mod stage_scan {
    use super::*;
    pub const CUSTOM_STAGE_SCAN: u8 = crate::stage_scan::CUSTOM_STAGE_SCAN;
    pub const STAGE_HEADER_LEN: usize = crate::stage_scan::STAGE_HEADER_LEN;
    pub use crate::stage_scan::test_internal::*;

    pub fn encode_io_stage_scan(
        payload: &IoStageScanPayload,
        footer_blobs: &[Bytes],
        http: crate::HttpUrlPolicy,
    ) -> exn::Result<Vec<u8>, IoError> {
        crate::stage_scan::encode_io_stage_scan(payload, footer_blobs, http)
    }

    pub fn decode_io_stage_scan(
        bytes: &[u8],
    ) -> exn::Result<(IoStageScanPayload, Vec<Bytes>, crate::HttpUrlPolicy), IoError> {
        crate::stage_scan::decode_io_stage_scan(bytes)
    }

    pub mod custom {
        pub use crate::stage_scan::custom::CustomStageScan;
        pub use crate::stage_scan::custom::MAX_CUSTOM_LOCATION_LEN;
        pub use crate::stage_scan::custom::MAX_CUSTOM_OPTIONS;
        pub use crate::stage_scan::custom::MAX_CUSTOM_STAGE_BLOBS;
        pub use crate::stage_scan::custom::MAX_CUSTOM_STAGE_PAYLOAD_BYTES;
        pub use crate::stage_scan::custom::decode_custom_stage_scan;
        pub use crate::stage_scan::custom::put_bytes;
        pub use crate::stage_scan::custom::put_len;
    }
}

pub mod storage_provider {}

pub mod text_source {
    use super::*;
    pub const SCHEMA_INFER_MAX_RECORDS: usize = crate::text_source::SCHEMA_INFER_MAX_RECORDS;
    pub use crate::text_source::csv::CsvStripeScanner;

    pub fn capture_input(reader: impl Read, limit: usize) -> exn::Result<Arc<[u8]>, IoError> {
        crate::text_source::capture_input(reader, limit)
    }

    pub fn open_text_file(
        key: &str,
        store: Option<&Arc<dyn ObjectStore>>,
        len: u64,
    ) -> exn::Result<Box<dyn Read + Send>, IoError> {
        crate::text_source::open_text_file(key, store, len)
    }

    pub fn read_byte_range(
        key: &str,
        store: Option<&Arc<dyn ObjectStore>>,
        start: u64,
        len: usize,
    ) -> exn::Result<Vec<u8>, IoError> {
        crate::text_source::read_byte_range(key, store, start, len)
    }

    pub trait TextTableSourceTestExt: Sized {
        fn open_input_bytes(
            name: impl Into<String>,
            bytes: Arc<[u8]>,
            format: Option<crate::TextFormat>,
            options: crate::TextScanOptions,
        ) -> exn::Result<Self, IoError>;
        fn open_reader(
            name: impl Into<String>,
            reader: impl Read,
            format: Option<crate::TextFormat>,
            options: crate::TextScanOptions,
        ) -> exn::Result<Self, IoError>;
        fn with_stripe_bytes(self, stripe_bytes: u64) -> Self;
        fn options_ref(&self) -> &crate::TextScanOptions;
        fn stdin_ref(&self) -> Option<&Arc<[u8]>>;
        fn stdin_mut(&mut self) -> &mut Option<Arc<[u8]>>;
        fn stripe_bytes_ref(&self) -> u64;
        fn stripe_bytes_mut(&mut self) -> &mut u64;
        fn files_len(&self) -> usize;
        fn first_file_key(&self) -> &str;
        fn set_first_file_key(&mut self, key: String);
        fn store_ref(&self) -> Option<&Arc<dyn ObjectStore>>;
        fn store_mut(&mut self) -> &mut Option<Arc<dyn ObjectStore>>;
    }

    impl TextTableSourceTestExt for crate::text_source::TextTableSource {
        fn open_input_bytes(
            name: impl Into<String>,
            bytes: Arc<[u8]>,
            format: Option<crate::TextFormat>,
            options: crate::TextScanOptions,
        ) -> exn::Result<Self, IoError> {
            Self::open_input_bytes(name, bytes, format, options)
        }
        fn open_reader(
            name: impl Into<String>,
            reader: impl Read,
            format: Option<crate::TextFormat>,
            options: crate::TextScanOptions,
        ) -> exn::Result<Self, IoError> {
            Self::open_reader(name, reader, format, options)
        }
        fn with_stripe_bytes(self, stripe_bytes: u64) -> Self {
            self.with_stripe_bytes(stripe_bytes)
        }
        fn options_ref(&self) -> &crate::TextScanOptions {
            &self.options
        }
        fn stdin_ref(&self) -> Option<&Arc<[u8]>> {
            self.stdin.as_ref()
        }
        fn stdin_mut(&mut self) -> &mut Option<Arc<[u8]>> {
            &mut self.stdin
        }
        fn stripe_bytes_ref(&self) -> u64 {
            self.stripe_bytes
        }
        fn stripe_bytes_mut(&mut self) -> &mut u64 {
            &mut self.stripe_bytes
        }
        fn files_len(&self) -> usize {
            crate::text_source::TextTableSource::files_len(self)
        }
        fn first_file_key(&self) -> &str {
            crate::text_source::TextTableSource::first_file_key(self)
        }
        fn set_first_file_key(&mut self, key: String) {
            crate::text_source::TextTableSource::set_first_file_key(self, key);
        }
        fn store_ref(&self) -> Option<&Arc<dyn ObjectStore>> {
            self.store.as_ref()
        }
        fn store_mut(&mut self) -> &mut Option<Arc<dyn ObjectStore>> {
            &mut self.store
        }
    }

    pub mod column {
        pub use crate::text_source::column::Column;
    }

    pub mod infer {
        pub use crate::text_source::infer::csv_value_fits;
        pub use crate::text_source::infer::csv_word;
        pub use crate::text_source::infer::json_word;
        pub use crate::text_source::infer::parse_iso_timestamp_micros;
    }

    pub mod jsonl {
        pub use crate::text_source::jsonl::Cell;
        pub use crate::text_source::jsonl::Projection;
    }
}

pub mod text_stream {
    pub use crate::text_stream::text_read_error;
}

pub mod uring {
    pub use crate::uring::*;
}

pub mod windows_file {
    pub use crate::windows_file::*;
}
