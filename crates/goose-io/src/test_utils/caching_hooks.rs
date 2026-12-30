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

//! Auth, credential, HTTP, policy, and cache test-utils hooks.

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
        caller_identity_for_host(
            goose_ir::GlobalContext::builder_from_host().build(),
            subject,
            jwt,
            expires,
        )
    }

    pub fn caller_identity_for_host(
        host: std::sync::Arc<goose_ir::GlobalContext>,
        subject: impl Into<String>,
        jwt: impl Into<std::sync::Arc<str>>,
        expires: u64,
    ) -> crate::auth::CallerIdentity {
        crate::auth::CallerIdentity {
            host,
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

        /// Region and service that sign requests to `endpoint`.
        pub fn signing_scope(
            endpoint: &str,
            region: Option<&str>,
            service: Option<&str>,
            credential_region: Option<&str>,
        ) -> exn::Result<(String, String), crate::IoError> {
            let scope = crate::aws_credentials::sigv4::SigV4Scope {
                region: region.map(str::to_owned),
                service: service.map(str::to_owned),
            };
            let identity = crate::aws_credentials::AwsCredentials {
                access_key_id: "id".into(),
                secret_access_key: "test-value".into(),
                session_token: None,
                region: credential_region.map(str::to_owned),
            };
            let auth =
                crate::aws_credentials::sigv4::SigV4Auth::with_static(&scope, endpoint, identity)?;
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
                let host = goose_ir::GlobalContext::builder_from_host().build();
                self.verify_for_host(&host, request)
            }

            pub fn verify_for_host(
                &self,
                host: &goose_ir::GlobalContext,
                request: &str,
            ) -> Result<(), &'static str> {
                let (head, body) = request.split_once("\r\n\r\n").ok_or("no head")?;
                let mut lines = head.lines();
                let mut start = lines.next().unwrap_or_default().split(' ');
                let method = start.next().unwrap_or_default();
                let target = start.next().ok_or("no target")?;
                let headers: std::collections::BTreeMap<String, &str> = lines
                    .filter_map(|line| line.split_once(':'))
                    .map(|(name, value)| (name.to_ascii_lowercase(), value.trim()))
                    .collect();
                let header = |name: &str| headers.get(name).copied().unwrap_or_default();

                let digest = reqsign_core::hash::hex_sha256(body.as_bytes());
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
                let now = host.now_unix_secs();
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
                    reqsign_core::hash::hex_sha256(canonical.as_bytes())
                );
                let mut key = format!("AWS4{}", self.secret_access_key).into_bytes();
                for part in scope.split('/') {
                    key = reqsign_core::hash::hmac_sha256(&key, part.as_bytes());
                }
                if reqsign_core::hash::hex_hmac_sha256(&key, text.as_bytes()) != signature {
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

pub mod caching {

    pub const MIN_HOT_DISK_BYTES: u64 = crate::caching::MIN_HOT_DISK_BYTES;
    pub const MAX_HOT_DISK_BYTES: u64 = crate::caching::MAX_HOT_DISK_BYTES;
    pub const MAX_REGION_BYTES: u64 = crate::caching::MAX_REGION_BYTES;
    pub const MAX_CACHE_REGIONS: u64 = crate::caching::MAX_CACHE_REGIONS;
    pub const TARGET_CACHE_REGIONS: u64 = crate::caching::TARGET_CACHE_REGIONS;
    pub const REGIONS_PER_APPEND_SHARD: u64 = crate::caching::REGIONS_PER_APPEND_SHARD;
    pub const FILL_BYTES_PER_SECOND_PER_SHARD: u64 =
        crate::caching::FILL_BYTES_PER_SECOND_PER_SHARD;
    pub const MAX_APPEND_SHARDS: u32 = crate::caching::MAX_APPEND_SHARDS;

    pub use crate::caching::leases::Flight;
    pub use crate::caching::leases::Flights;
    pub use crate::caching::leases::LazyTier;
    pub use crate::caching::leases::Leader;
    pub use crate::caching::leases::LeaseKey;
    pub use crate::caching::leases::RefillMode;
    pub use crate::caching::leases::VersionLease;
    pub use crate::caching::refill::MAX_REFILL_BATCHES;
    pub use crate::caching::refill::ScanRefill;

    pub mod origins {
        pub use crate::caching::origins::CacheOrigins;
    }

    pub fn configs_for_volume(
        settings: &crate::caching::CacheSettings,
        volume: crate::SpillVolumeSnapshot,
        parallelism: usize,
    ) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), crate::IoError> {
        settings.auto_configs(Some(volume), parallelism)
    }

    pub fn region_bytes(disk_bytes: u64, block: u64) -> u64 {
        crate::caching::region_bytes(disk_bytes, block)
    }

    pub fn is_transient_cache_error(kind: cache2::ErrorKind) -> bool {
        crate::caching::is_transient_cache_error(kind)
    }

    pub fn evict_oldest_half(entries: &mut std::collections::HashMap<LeaseKey, VersionLease>) {
        crate::caching::evict_oldest_half(entries);
    }

    pub fn file_handle_version(file: &std::fs::File) -> exn::Result<(u64, u64), crate::IoError> {
        crate::object_store::local::file_handle_version(file)
    }

    pub fn regular_file_version(path: &std::path::Path) -> Option<(u64, u64)> {
        crate::object_store::local::regular_file_version(path)
    }

    pub fn regular_file_handle_version(file: &std::fs::File) -> Option<(u64, u64)> {
        crate::object_store::local::regular_file_handle_version(file)
    }

    pub trait CacheSettingsTestExt {
        fn for_container(limit: Option<usize>) -> Self;
        fn configs(
            &self,
        ) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), crate::IoError>;
        fn configs_for(
            &self,
            parallelism: usize,
        ) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), crate::IoError>;
        fn config(
            &self,
            read_wait: std::time::Duration,
            parallelism: usize,
        ) -> exn::Result<cache2::CacheConfig, crate::IoError>;
        fn config_with_region(
            &self,
            read_wait: std::time::Duration,
            parallelism: usize,
            region: u64,
        ) -> exn::Result<cache2::CacheConfig, crate::IoError>;
    }

    impl CacheSettingsTestExt for crate::caching::CacheSettings {
        fn for_container(limit: Option<usize>) -> Self {
            Self::for_container(limit)
        }
        fn configs(
            &self,
        ) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), crate::IoError> {
            self.configs()
        }
        fn configs_for(
            &self,
            parallelism: usize,
        ) -> exn::Result<(cache2::CacheConfig, cache2::CacheConfig), crate::IoError> {
            self.configs_for(parallelism)
        }
        fn config(
            &self,
            read_wait: std::time::Duration,
            parallelism: usize,
        ) -> exn::Result<cache2::CacheConfig, crate::IoError> {
            self.config(read_wait, parallelism)
        }
        fn config_with_region(
            &self,
            read_wait: std::time::Duration,
            parallelism: usize,
            region: u64,
        ) -> exn::Result<cache2::CacheConfig, crate::IoError> {
            self.config_with_region(read_wait, parallelism, region)
        }
    }

    pub trait CachingObjectStoreTestExt: Sized {
        fn open_configured(
            host: std::sync::Arc<goose_ir::GlobalContext>,
            dir: &std::path::Path,
            settings: &crate::caching::CacheSettings,
            configs: (cache2::CacheConfig, cache2::CacheConfig),
            inner: std::sync::Arc<dyn crate::ObjectStore>,
        ) -> exn::Result<Self, crate::IoError>;
        fn lease_key(key: &str, namespace: Option<&str>) -> LeaseKey;
        fn read<'a>(
            &'a self,
            obj_key: &'a str,
            ranges: &'a [crate::object_store::ByteRange],
            opts: crate::object_store::CoalesceOptions,
            hint: crate::caching::CacheHint,
            pinned: Option<crate::object_store::ObjectReadMetadata>,
        ) -> impl std::future::Future<Output = exn::Result<Vec<bytes::Bytes>, crate::IoError>> + Send + 'a;
        fn read_cached<'a>(
            &'a self,
            obj_key: &'a str,
            ranges: &'a [crate::object_store::ByteRange],
            opts: crate::object_store::CoalesceOptions,
            hint: crate::caching::CacheHint,
            pinned: Option<crate::object_store::ObjectReadMetadata>,
            refill: RefillMode,
        ) -> impl std::future::Future<Output = exn::Result<Vec<bytes::Bytes>, crate::IoError>> + Send + 'a;
        fn block_keys<'a>(
            &'a self,
            obj_key: &'a str,
            namespace: Option<&'a str>,
            version: u64,
            hint: crate::caching::CacheHint,
        ) -> Box<dyn Fn(u32) -> Vec<u8> + 'a>;
        fn flights_ref(&self) -> &std::sync::Arc<Flights>;
        fn hot_ref(&self) -> &std::sync::Arc<LazyTier>;
        fn scan_ref(&self) -> &std::sync::Arc<LazyTier>;
        fn bypasses_ref(&self) -> &std::sync::Arc<std::sync::atomic::AtomicU64>;
        fn refill_ref(&self) -> &std::sync::Arc<ScanRefill>;
    }

    impl CachingObjectStoreTestExt for crate::caching::CachingObjectStore {
        fn open_configured(
            host: std::sync::Arc<goose_ir::GlobalContext>,
            dir: &std::path::Path,
            settings: &crate::caching::CacheSettings,
            configs: (cache2::CacheConfig, cache2::CacheConfig),
            inner: std::sync::Arc<dyn crate::ObjectStore>,
        ) -> exn::Result<Self, crate::IoError> {
            Self::open_configured(host, dir, settings, configs, inner)
        }
        fn lease_key(key: &str, namespace: Option<&str>) -> LeaseKey {
            Self::lease_key(key, namespace)
        }
        fn read<'a>(
            &'a self,
            obj_key: &'a str,
            ranges: &'a [crate::object_store::ByteRange],
            opts: crate::object_store::CoalesceOptions,
            hint: crate::caching::CacheHint,
            pinned: Option<crate::object_store::ObjectReadMetadata>,
        ) -> impl std::future::Future<Output = exn::Result<Vec<bytes::Bytes>, crate::IoError>> + Send + 'a
        {
            self.read(obj_key, ranges, opts, hint, pinned)
        }
        fn read_cached<'a>(
            &'a self,
            obj_key: &'a str,
            ranges: &'a [crate::object_store::ByteRange],
            opts: crate::object_store::CoalesceOptions,
            hint: crate::caching::CacheHint,
            pinned: Option<crate::object_store::ObjectReadMetadata>,
            refill: RefillMode,
        ) -> impl std::future::Future<Output = exn::Result<Vec<bytes::Bytes>, crate::IoError>> + Send + 'a
        {
            self.read_cached(obj_key, ranges, opts, hint, pinned, refill)
        }
        fn block_keys<'a>(
            &'a self,
            obj_key: &'a str,
            namespace: Option<&'a str>,
            version: u64,
            hint: crate::caching::CacheHint,
        ) -> Box<dyn Fn(u32) -> Vec<u8> + 'a> {
            Box::new(self.block_keys(obj_key, namespace, version, hint))
        }
        fn flights_ref(&self) -> &std::sync::Arc<Flights> {
            &self.flights
        }
        fn hot_ref(&self) -> &std::sync::Arc<LazyTier> {
            &self.hot
        }
        fn scan_ref(&self) -> &std::sync::Arc<LazyTier> {
            &self.scan
        }
        fn bypasses_ref(&self) -> &std::sync::Arc<std::sync::atomic::AtomicU64> {
            &self.bypasses
        }
        fn refill_ref(&self) -> &std::sync::Arc<ScanRefill> {
            &self.refill
        }
    }

    pub trait LocalFileStoreTestExt {
        fn version<'a>(
            &'a self,
            key: &'a str,
        ) -> crate::object_store::BoxFuture<'a, exn::Result<Option<(u64, u64)>, crate::IoError>>;
        fn metrics_ref(&self) -> &crate::ObjectStoreMetrics;
    }

    impl LocalFileStoreTestExt for crate::object_store::local::LocalFileStore {
        fn version<'a>(
            &'a self,
            key: &'a str,
        ) -> crate::object_store::BoxFuture<'a, exn::Result<Option<(u64, u64)>, crate::IoError>>
        {
            <Self as crate::ObjectStore>::version(self, key)
        }
        fn metrics_ref(&self) -> &crate::ObjectStoreMetrics {
            &self.metrics
        }
    }
}

pub mod credentials {

    pub fn grant_fingerprint(grant: &crate::credentials::ScopedGrant) -> u64 {
        crate::credentials::grant_fingerprint(grant)
    }

    pub trait ScopedGrantTestExt {
        fn endpoint_policy(&self) -> crate::HttpUrlPolicy;
    }

    impl ScopedGrantTestExt for crate::credentials::ScopedGrant {
        fn endpoint_policy(&self) -> crate::HttpUrlPolicy {
            self.endpoint_policy()
        }
    }

    pub type EnclosingGrant<'a> = exn::Result<
        Option<std::borrow::Cow<'a, (crate::credentials::ScopedGrant, Option<i64>)>>,
        crate::IoError,
    >;

    pub trait StorageCredentialsTestExt: Sized {
        fn aws_workload(&self) -> Option<&std::sync::Arc<crate::aws_credentials::chain::Resolver>>;
        fn with_aws_workload(
            self,
            resolver: std::sync::Arc<crate::aws_credentials::chain::Resolver>,
        ) -> exn::Result<Self, crate::IoError>;
        fn lookup_enclosing(&self, location: &str) -> EnclosingGrant<'_>;
        fn lookup_enclosing_async<'a>(
            &'a self,
            location: &'a str,
        ) -> impl std::future::Future<Output = EnclosingGrant<'a>> + Send + 'a;
    }

    impl StorageCredentialsTestExt for crate::credentials::StorageCredentials {
        fn aws_workload(&self) -> Option<&std::sync::Arc<crate::aws_credentials::chain::Resolver>> {
            self.aws_workload()
        }
        fn with_aws_workload(
            self,
            resolver: std::sync::Arc<crate::aws_credentials::chain::Resolver>,
        ) -> exn::Result<Self, crate::IoError> {
            self.with_aws_workload(resolver)
        }
        fn lookup_enclosing(&self, location: &str) -> EnclosingGrant<'_> {
            self.lookup_enclosing(location)
        }
        fn lookup_enclosing_async<'a>(
            &'a self,
            location: &'a str,
        ) -> impl std::future::Future<Output = EnclosingGrant<'a>> + Send + 'a {
            self.lookup_enclosing_async(location)
        }
    }
}

pub mod delegation {
    pub use crate::delegation::secure_url;

    pub trait MountSpecTestExt {
        fn set_delegated_auth(&mut self, mode: Option<crate::mounts::AuthMode>);
        fn delegated_token<'a>(
            &'a self,
            identity: &'a crate::auth::CallerIdentity,
        ) -> impl std::future::Future<Output = exn::Result<String, crate::IoError>> + Send + 'a;
    }

    impl MountSpecTestExt for crate::mounts::MountSpec {
        fn set_delegated_auth(&mut self, mode: Option<crate::mounts::AuthMode>) {
            self.delegated_auth = mode;
        }
        fn delegated_token<'a>(
            &'a self,
            identity: &'a crate::auth::CallerIdentity,
        ) -> impl std::future::Future<Output = exn::Result<String, crate::IoError>> + Send + 'a
        {
            crate::mounts::MountSpec::delegated_token(self, identity)
        }
    }
}

pub mod global {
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
        fn runtime(&self) -> std::sync::Arc<IoRuntime>;
        fn retain_uncertain_uploads<'a>(&self, keys: impl IntoIterator<Item = &'a str>);
        fn take_uncertain_uploads(&self, prefix: &str) -> bool;
        fn uncertain_publishes_ref(&self) -> &parking_lot::Mutex<UncertainPublishes>;
        fn io_semaphore_ref(&self) -> &std::sync::Arc<asyncband::semaphore::Semaphore>;
        fn read<'a, T: Send + 'a>(
            &'a self,
            store: &'a dyn crate::ObjectStore,
            bytes: u64,
            f: impl std::future::Future<Output = exn::Result<T, crate::IoError>> + Send + 'a,
        ) -> impl std::future::Future<Output = exn::Result<T, crate::IoError>> + Send + 'a;
    }

    impl IoGlobalContextTestExt for IoGlobalContext {
        fn runtime(&self) -> std::sync::Arc<IoRuntime> {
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
        fn io_semaphore_ref(&self) -> &std::sync::Arc<asyncband::semaphore::Semaphore> {
            &self.io_semaphore
        }
        fn read<'a, T: Send + 'a>(
            &'a self,
            store: &'a dyn crate::ObjectStore,
            bytes: u64,
            f: impl std::future::Future<Output = exn::Result<T, crate::IoError>> + Send + 'a,
        ) -> impl std::future::Future<Output = exn::Result<T, crate::IoError>> + Send + 'a {
            self.read(store, bytes, f)
        }
    }
}

pub mod http_client {

    pub fn validate_http_url(url: &str) -> exn::Result<reqwest::Url, crate::IoError> {
        crate::http_client::validate_http_url(url)
    }

    pub async fn catalog_request(
        method: &str,
        url: &str,
        body: Option<&[u8]>,
        headers: &[(&str, &str)],
        timeout: Option<std::time::Duration>,
        policy: crate::HttpUrlPolicy,
        retry: bool,
    ) -> exn::Result<crate::http_client::HttpResponse, crate::IoError> {
        crate::http_client::catalog_request(method, url, body, headers, timeout, policy, retry)
            .await
    }
}

pub mod policy {
    pub use crate::policy::HttpUrlPolicy;
    pub use crate::policy::LocalPathPolicy;
    pub use crate::policy::LocationPolicy;
}

pub mod secrets {

    pub trait SecretSpecTestExt {
        fn name_ref(&self) -> &str;
        fn option(&self, key: &str) -> Option<&str>;
        fn optional_aws_identity(
            &self,
        ) -> exn::Result<Option<crate::aws_credentials::AwsCredentials>, crate::IoError>;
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
        ) -> exn::Result<Option<crate::aws_credentials::AwsCredentials>, crate::IoError> {
            self.optional_aws_identity()
        }
        fn aws_workload_chain(&self) -> Option<&crate::aws_credentials::chain::Chain> {
            self.aws_workload_chain()
        }
    }
}
