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

use std::fmt;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;

pub(crate) mod client;
pub(crate) mod diagnostic;
pub(crate) mod export;
pub(crate) mod layers;

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

use crate::cli::ShuffleCompressionArg;
use crate::cli::ShuffleModeArg;
use crate::cli::WorkerTransportArg;
use crate::error::CliError;

/// Human-readable byte capacity parsed with `goose_ir::parse_byte_size`, supporting raw byte
/// integers and SI (`K`/`KB`, `M`/`MB`, `G`/`GB`, `T`/`TB`, `P`/`PB`, `E`/`EB`) or IEC
/// (`Ki`/`KiB`, `Mi`/`MiB`, `Gi`/`GiB`, `Ti`/`TiB`, `Pi`/`PiB`, `Ei`/`EiB`) suffixes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(pub u64);

impl ByteSize {
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    pub fn as_usize(self) -> exn::Result<usize, CliError> {
        usize::try_from(self.0).map_err(|_| {
            CliError::invalid_arg(format!(
                "Byte size '{}' exceeds addressable usize capacity",
                self.0
            ))
            .into()
        })
    }
}

impl FromStr for ByteSize {
    type Err = CliError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        goose_ir::parse_byte_size(raw)
            .map(Self)
            .map_err(|err| CliError::invalid_arg(err.to_string()))
    }
}

impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const TIB: u64 = 1u64 << 40;
        const GIB: u64 = 1u64 << 30;
        const MIB: u64 = 1u64 << 20;
        const KIB: u64 = 1u64 << 10;

        if self.0 == 0 {
            write!(f, "0B")
        } else if self.0.is_multiple_of(TIB) {
            write!(f, "{}TiB", self.0 / TIB)
        } else if self.0.is_multiple_of(GIB) {
            write!(f, "{}GiB", self.0 / GIB)
        } else if self.0.is_multiple_of(MIB) {
            write!(f, "{}MiB", self.0 / MIB)
        } else if self.0.is_multiple_of(KIB) {
            write!(f, "{}KiB", self.0 / KIB)
        } else {
            write!(f, "{}B", self.0)
        }
    }
}

impl Serialize for ByteSize {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for ByteSize {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ByteSizeVisitor;

        impl serde::de::Visitor<'_> for ByteSizeVisitor {
            type Value = ByteSize;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a non-negative byte integer or size string such as '512MiB' or '2GiB'")
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(ByteSize(value))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                u64::try_from(value)
                    .map(ByteSize)
                    .map_err(|_| E::custom("byte size cannot be negative"))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                goose_ir::parse_byte_size(value)
                    .map(ByteSize)
                    .map_err(E::custom)
            }
        }

        if deserializer.is_human_readable() {
            deserializer.deserialize_any(ByteSizeVisitor)
        } else {
            deserializer.deserialize_u64(ByteSizeVisitor)
        }
    }
}

/// Human-readable whole-second duration setting backed by `goose_ir::DurationSpec`,
/// accepting bare integer seconds as well as explicit duration units (`30s`, `5m`, `24h`,
/// or whole-second millisecond values like `1000ms`). Sub-second remainders are rejected
/// so `*_secs` settings never silently truncate to `0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DurationSecs(pub goose_ir::DurationSpec);

impl DurationSecs {
    pub const fn from_secs(secs: u64) -> Self {
        Self(goose_ir::DurationSpec::from_secs(secs))
    }

    pub const fn as_duration(self) -> std::time::Duration {
        self.0.as_duration()
    }

    pub const fn as_secs(self) -> u64 {
        self.0.as_secs()
    }

    pub fn checked_millis(self) -> Option<u64> {
        self.0.checked_millis()
    }

    fn parse_whole_secs(raw: &str) -> Result<Self, String> {
        let spec = goose_ir::DurationSpec::parse_secs(raw).map_err(|err| err.to_string())?;
        if !spec.is_whole_secs() {
            return Err(format!(
                "invalid duration '{raw}': must be a whole number of seconds (for example '30s', '5m', '24h', or integer seconds)"
            ));
        }
        Ok(Self(spec))
    }
}

impl From<u64> for DurationSecs {
    fn from(secs: u64) -> Self {
        Self::from_secs(secs)
    }
}

impl FromStr for DurationSecs {
    type Err = CliError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::parse_whole_secs(raw).map_err(CliError::invalid_arg)
    }
}

impl fmt::Display for DurationSecs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Serialize for DurationSecs {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0.as_secs())
    }
}

impl<'de> Deserialize<'de> for DurationSecs {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct DurationSecsVisitor;

        impl serde::de::Visitor<'_> for DurationSecsVisitor {
            type Value = DurationSecs;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(
                    "an integer number of seconds or a whole-second duration string such as '30s' or '5m'",
                )
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(DurationSecs::from_secs(value))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                u64::try_from(value)
                    .map(DurationSecs::from_secs)
                    .map_err(|_| E::custom("duration cannot be negative"))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                DurationSecs::parse_whole_secs(value).map_err(E::custom)
            }
        }

        deserializer.deserialize_any(DurationSecsVisitor)
    }
}

/// Resolved coordinator URL and bearer credential.
pub struct CoordinatorTarget {
    pub endpoint: String,
    pub token: Option<String>,
}

/// TOML settings shared by SQL clients and coordinators (5 orthogonal sections).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfigFile {
    pub client: ClientSection,
    pub connection: BTreeMap<String, NamedConnection>,
    pub execution: ExecutionSection,
    pub server: ServerSection,
    pub auth: AuthSection,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct CatalogAccessSpec {
    pub public: bool,
    pub allow_roles: Vec<String>,
    pub maintain_roles: Option<Vec<String>>,
    pub write_roles: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum StageExecutionModeArg {
    #[default]
    Auto,
    Interactive,
    Batch,
}

impl StageExecutionModeArg {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Interactive => "interactive",
            Self::Batch => "batch",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ClientSection {
    pub catalog: Option<String>,
    pub workspace: Option<String>,
    pub connect: Option<String>,
    pub format: Option<crate::cli::OutputFormat>,
    pub ascii: Option<bool>,
    pub expanded: Option<ExpandedMode>,
    pub timing: Option<bool>,
    pub ai_cmd: Option<String>,
    pub max_rows: Option<usize>,
    pub null_value: Option<String>,
    pub show_types: Option<bool>,
    pub max_col_width: Option<usize>,
    pub float_digits: Option<usize>,
    pub color: Option<bool>,
    pub history_hints: Option<bool>,
    pub edit_mode: Option<EditMode>,
    pub completion: Option<CompletionStyle>,
    pub history_file: Option<PathBuf>,
    pub history_size: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum CompletionStyle {
    #[default]
    List,
    Circular,
}

impl<'de> Deserialize<'de> for CompletionStyle {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        Self::parse(&text).map_err(|_| serde::de::Error::custom("invalid completion style"))
    }
}

impl CompletionStyle {
    pub fn parse(value: &str) -> exn::Result<Self, CliError> {
        <Self as clap::ValueEnum>::from_str(value, true)
            .map_err(|_| CliError::invalid_arg("completion expects list or circular").into())
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::List => "list",
            Self::Circular => "circular",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum ExpandedMode {
    #[default]
    Off,
    On,
    Auto,
}

impl<'de> Deserialize<'de> for ExpandedMode {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        Self::parse(&text).map_err(|_| serde::de::Error::custom("invalid expanded mode"))
    }
}

impl ExpandedMode {
    pub fn parse(value: &str) -> exn::Result<Self, CliError> {
        <Self as clap::ValueEnum>::from_str(value, true)
            .map_err(|_| CliError::invalid_arg("expanded expects off, on, or auto").into())
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::On => "on",
            Self::Auto => "auto",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum EditMode {
    #[default]
    Emacs,
    Vi,
}

impl<'de> Deserialize<'de> for EditMode {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        Self::parse(&text).map_err(|_| serde::de::Error::custom("invalid edit mode"))
    }
}

impl EditMode {
    pub fn parse(value: &str) -> exn::Result<Self, CliError> {
        <Self as clap::ValueEnum>::from_str(value, true)
            .map_err(|_| CliError::invalid_arg("edit_mode expects emacs or vi").into())
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Emacs => "emacs",
            Self::Vi => "vi",
        }
    }
}

/// Each endpoint and its credential path are replaced together across layers.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedConnection {
    pub endpoint: String,
    pub token_file: Option<PathBuf>,
}

impl std::fmt::Debug for NamedConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamedConnection")
            .field("endpoint", &goose_io::redact_uri(&self.endpoint))
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ServerSection {
    pub allow_local_paths: Option<bool>,
    pub grants: Vec<String>,
    pub read_only: Option<bool>,
    pub cors_allow_origins: Vec<String>,
    pub catalog: Option<String>,
    pub workspace: Option<String>,
    pub http: Option<String>,
    pub pg_port: Option<u16>,
    pub auto_compact: Option<bool>,
    pub shuffle_mode: Option<ShuffleModeArg>,
    pub shuffle_compression: Option<ShuffleCompressionArg>,
    pub shuffle_uri: Option<String>,
    pub remote_spill_uri: Option<String>,
    pub slow_query_ms: Option<u64>,
    pub max_concurrent_jobs: Option<usize>,
    pub max_queued_jobs: Option<usize>,
    pub state_uri: Option<String>,
    pub job_store_tier: Option<String>,
    pub worker_transport: Option<WorkerTransportArg>,
    pub max_input_rows: Option<usize>,
    #[serde(alias = "max_input_bytes")]
    pub max_input: Option<ByteSize>,
    pub result_cache_bytes: Option<ByteSize>,
    pub drain_timeout: Option<DurationSecs>,
    pub idle_exit: Option<DurationSecs>,
    pub scale_out_threshold: Option<ByteSize>,
    pub max_local_scan: Option<ByteSize>,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct AuthSection {
    pub cluster_token_file: Option<PathBuf>,
    pub cluster_token_files: Vec<PathBuf>,
    #[serde(skip_serializing)]
    pub tokens: Vec<StaticEntry>,
    #[serde(skip_serializing)]
    pub hmac_secret: Option<String>,
    pub hmac_secret_file: Option<PathBuf>,
    pub hmac_issuer: Option<String>,
    pub hmac_audience: Option<String>,
    pub oidc_issuer: Option<String>,
    pub oidc_audience: Option<String>,
    pub oidc_jwks_uri: Option<String>,
    pub tenant_claim: Option<String>,
    #[serde(skip_serializing)]
    pub token: Option<String>,
    pub token_file: Option<PathBuf>,
    pub default_deny: Option<bool>,
    pub catalogs: BTreeMap<String, CatalogAccessSpec>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticEntry {
    pub token: Option<String>,
    pub sha256: Option<String>,
    pub subject: String,
    /// Tenant of the principal; single-tenant configurations may omit it.
    #[serde(default = "default_static_tenant")]
    pub tenant: String,
    pub scopes: Option<std::collections::BTreeSet<String>>,
    #[serde(default)]
    pub roles: Vec<String>,
    #[serde(default)]
    pub quota: goose_io::auth::PrincipalQuota,
}

fn default_static_tenant() -> String {
    goose_ir::tenant::DEFAULT_TENANT_ID.to_owned()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ExecutionSection {
    pub threads: Option<usize>,
    pub memory_limit: Option<ByteSize>,
    pub scratch_dir: Option<PathBuf>,
    pub cache_dir: Option<PathBuf>,
    pub cache_disk: Option<ByteSize>,
    pub cache_memory: Option<ByteSize>,
    pub timeout: Option<DurationSecs>,
    pub max_scan: Option<ByteSize>,
    pub stage_execution_mode: Option<StageExecutionModeArg>,
}

impl std::fmt::Debug for AuthSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthSection")
            .field(
                "configured",
                &(self.token.is_some()
                    || self.token_file.is_some()
                    || self.cluster_token_file.is_some()
                    || !self.cluster_token_files.is_empty()
                    || !self.tokens.is_empty()
                    || self.hmac_secret.is_some()
                    || self.hmac_secret_file.is_some()
                    || self.oidc_issuer.is_some()
                    || self.oidc_jwks_uri.is_some()
                    || !self.catalogs.is_empty()
                    || self.default_deny.is_some()),
            )
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ServerSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerSection")
            .field(
                "catalog",
                &(self.catalog.as_deref().map(goose_io::redact_uri)),
            )
            .field("http", &(self.http))
            .field("allow_local_paths", &(self.allow_local_paths))
            .finish_non_exhaustive()
    }
}

impl ServerConfigFile {
    #[cfg(feature = "test-utils")]
    pub fn load_from_path(
        ctx: &goose_ir::GlobalContext,
        path: &Path,
    ) -> exn::Result<Self, CliError> {
        Ok(
            layers::Settings::from_paths(ctx, vec![(layers::Layer::Explicit, path.to_owned())])?
                .file,
        )
    }

    pub(crate) fn auth_credential_with_console(
        &self,
        ctx: &goose_ir::GlobalContext,
        console: crate::execution_log::ConsoleLog,
    ) -> exn::Result<Option<String>, CliError> {
        resolve_explicit_credential_with_console(
            ctx,
            self.auth.token.as_deref(),
            self.auth.token_file.as_deref(),
            console,
        )
    }
}

pub(crate) fn resolve_config_path(
    ctx: &goose_ir::GlobalContext,
    p: &Path,
    base_dir: &Path,
) -> exn::Result<PathBuf, CliError> {
    if let Ok(tail) = p.strip_prefix("~") {
        let home = ctx
            .home_dir()
            .ok_or_else(|| CliError::internal("Cannot resolve home directory"))?;
        Ok(home.join(tail))
    } else if p.is_absolute() {
        Ok(p.to_path_buf())
    } else {
        Ok(base_dir.join(p))
    }
}

pub(crate) fn non_empty_env_in(ctx: &goose_ir::GlobalContext, key: &str) -> Option<String> {
    ctx.non_empty_env(key)
}

// Bridge for `copy.rs` until `copy.rs` threads an explicit `GlobalContext`.
pub(crate) fn non_empty_env(key: &str) -> Option<String> {
    non_empty_env_in(goose_ir::GlobalContext::global(), key)
}

pub(crate) fn parse_bool_env(
    ctx: &goose_ir::GlobalContext,
    key: &str,
    accept_yes_no: bool,
    error_message: &str,
) -> exn::Result<Option<bool>, CliError> {
    let Some(raw) = non_empty_env_in(ctx, key) else {
        return Ok(None);
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" => Ok(Some(true)),
        "0" | "false" => Ok(Some(false)),
        "yes" | "on" if accept_yes_no => Ok(Some(true)),
        "no" | "off" if accept_yes_no => Ok(Some(false)),
        _ => exn::bail!(CliError::invalid_arg(error_message)),
    }
}

pub(crate) fn insecure_no_auth(
    ctx: &goose_ir::GlobalContext,
    flag: bool,
) -> exn::Result<bool, CliError> {
    let env_enabled = parse_bool_env(
        ctx,
        "GOOSE_INSECURE_NO_AUTH",
        false,
        "GOOSE_INSECURE_NO_AUTH must be true or false",
    )?
    .unwrap_or(false);
    Ok(flag || env_enabled)
}

pub fn resolve_bool_env(
    ctx: &goose_ir::GlobalContext,
    flag: bool,
    key: &str,
    fallback: bool,
) -> exn::Result<bool, CliError> {
    if flag {
        return Ok(true);
    }
    Ok(
        parse_bool_env(ctx, key, false, &format!("{key} must be true or false"))?
            .unwrap_or(fallback),
    )
}

pub(crate) fn resolve_allow_local_paths(
    ctx: &goose_ir::GlobalContext,
    flag: bool,
    fallback: bool,
) -> exn::Result<bool, CliError> {
    resolve_bool_env(ctx, flag, "GOOSE_ALLOW_LOCAL_PATHS", fallback)
}

/// Resolves explicit `--grant` entries from CLI flags, `GOOSE_GRANTS`, or `[server].grants`
/// (CLI overrides env overrides config file, matching `cors_allow_origin` precedence).
pub fn resolve_grants(
    ctx: &goose_ir::GlobalContext,
    cli_grants: &[String],
    file_grants: &[String],
) -> exn::Result<Vec<goose_io::policy::LocationGrant>, CliError> {
    let raw: Vec<String> = if !cli_grants.is_empty() {
        cli_grants.to_vec()
    } else if let Some(env_val) = non_empty_env_in(ctx, "GOOSE_GRANTS") {
        let entries: Vec<String> = env_val
            .split([',', '\n'])
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        if entries.is_empty() {
            exn::bail!(CliError::invalid_arg(
                "GOOSE_GRANTS cannot contain only empty separators"
            ));
        }
        entries
    } else {
        file_grants.to_vec()
    };
    raw.into_iter()
        .map(|spec| goose_io::policy::LocationGrant::parse(&spec).map_err(CliError::from_io))
        .collect()
}

pub(crate) fn parse_env_size(
    ctx: &goose_ir::GlobalContext,
    key: &str,
) -> exn::Result<Option<ByteSize>, CliError> {
    match non_empty_env_in(ctx, key) {
        Some(raw) => ByteSize::from_str(&raw)
            .map(Some)
            .map_err(|e| CliError::invalid_arg(format!("Invalid {key}='{raw}': {e}")).into()),
        None => Ok(None),
    }
}

pub(crate) fn parse_env_duration_secs(
    ctx: &goose_ir::GlobalContext,
    key: &str,
) -> exn::Result<Option<DurationSecs>, CliError> {
    match non_empty_env_in(ctx, key) {
        Some(raw) => DurationSecs::from_str(&raw)
            .map(Some)
            .map_err(|e| CliError::invalid_arg(format!("Invalid {key}='{raw}': {e}")).into()),
        None => Ok(None),
    }
}

fn parse_env_int<T: std::str::FromStr>(
    ctx: &goose_ir::GlobalContext,
    key: &str,
) -> exn::Result<Option<T>, CliError> {
    match non_empty_env_in(ctx, key) {
        Some(raw) => raw.trim().parse::<T>().map(Some).map_err(|_| {
            CliError::invalid_arg(format!("Invalid {key} value '{raw}': expected integer")).into()
        }),
        None => Ok(None),
    }
}

pub(crate) fn parse_env_usize(
    ctx: &goose_ir::GlobalContext,
    key: &str,
) -> exn::Result<Option<usize>, CliError> {
    parse_env_int(ctx, key)
}

pub(crate) fn resolve_bearer_credential(
    ctx: &goose_ir::GlobalContext,
    token: Option<&str>,
    token_file: Option<&Path>,
    fallback: impl FnOnce() -> exn::Result<Option<String>, CliError>,
) -> exn::Result<Option<String>, CliError> {
    resolve_bearer_credential_with_console(
        ctx,
        token,
        token_file,
        fallback,
        crate::execution_log::ConsoleLog::default(),
    )
}

pub(crate) fn resolve_bearer_credential_with_console(
    ctx: &goose_ir::GlobalContext,
    token: Option<&str>,
    token_file: Option<&Path>,
    fallback: impl FnOnce() -> exn::Result<Option<String>, CliError>,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<Option<String>, CliError> {
    if let Some(token) = resolve_explicit_credential_with_console(ctx, token, token_file, console)?
    {
        return Ok(Some(token));
    }
    if let Some(token) = env_credential_with_console(ctx, console)? {
        return Ok(Some(token));
    }
    fallback()
}

fn resolve_explicit_credential_with_console(
    ctx: &goose_ir::GlobalContext,
    token: Option<&str>,
    token_file: Option<&Path>,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<Option<String>, CliError> {
    if token.is_some() && token_file.is_some() {
        return Err(
            CliError::invalid_arg("Choose either --token or --token-file, not both").into(),
        );
    }
    if let Some(t) = token {
        return Ok(Some(t.to_string()));
    }
    if let Some(path) = token_file {
        return read_token_with_console(ctx, path, console).map(Some);
    }
    Ok(None)
}

fn env_credential_with_console(
    ctx: &goose_ir::GlobalContext,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<Option<String>, CliError> {
    let credential = |key: &str| {
        ctx.env_var_os(key)
            .map(|value| {
                value
                    .into_string()
                    .ok()
                    .filter(|v| !v.trim().is_empty())
                    .ok_or_else(|| CliError::invalid_arg(format!("{key} must be non-empty UTF-8")))
            })
            .transpose()
    };
    if let Some(t) = credential("GOOSE_TOKEN")? {
        return Ok(Some(t));
    }
    if let Some(file) = credential("GOOSE_TOKEN_FILE")? {
        return read_token_with_console(ctx, Path::new(&file), console).map(Some);
    }
    Ok(None)
}

#[cfg(feature = "test-utils")]
pub fn cluster_credentials(
    ctx: &goose_ir::GlobalContext,
    explicit: Option<&Path>,
    file: &AuthSection,
) -> exn::Result<Vec<String>, CliError> {
    cluster_credentials_with_console(
        ctx,
        explicit,
        file,
        crate::execution_log::ConsoleLog::default(),
    )
}

pub(crate) fn cluster_credentials_with_console(
    ctx: &goose_ir::GlobalContext,
    explicit: Option<&Path>,
    file: &AuthSection,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<Vec<String>, CliError> {
    let env_path = non_empty_env_in(ctx, "GOOSE_CLUSTER_TOKEN_FILE").map(PathBuf::from);
    let paths = if let Some(path) = explicit.or(env_path.as_deref()) {
        vec![path]
    } else if let Some(path) = file.cluster_token_file.as_deref() {
        if !file.cluster_token_files.is_empty() {
            exn::bail!(CliError::invalid_arg(
                "Choose cluster_token_file or cluster_token_files"
            ));
        }
        vec![path]
    } else {
        file.cluster_token_files
            .iter()
            .map(PathBuf::as_path)
            .collect()
    };
    let mut tokens = Vec::new();
    for path in paths {
        let text = read_credential_file(ctx, path, console)?;
        let start = tokens.len();
        for line in text.lines() {
            if line.trim().is_empty() || line.trim_start().starts_with('#') {
                continue;
            }
            if !goose_io::auth::valid_bearer(line) {
                exn::bail!(CliError::auth_required("Invalid cluster credential"));
            }
            tokens.push(line.to_owned());
        }
        if tokens.len() == start {
            exn::bail!(CliError::auth_required("Empty cluster credential file"));
        }
    }
    Ok(tokens)
}

pub(crate) fn read_token(
    ctx: &goose_ir::GlobalContext,
    path: &Path,
) -> exn::Result<String, CliError> {
    read_token_with_console(ctx, path, crate::execution_log::ConsoleLog::default())
}

pub(crate) fn read_token_with_console(
    ctx: &goose_ir::GlobalContext,
    path: &Path,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<String, CliError> {
    let value = read_credential_file(ctx, path, console)?;
    if !goose_io::auth::valid_bearer(&value) {
        return Err(CliError::auth_required("Invalid credential file").into());
    }
    Ok(value)
}

fn read_credential_file(
    ctx: &goose_ir::GlobalContext,
    path: &Path,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<String, CliError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if std::fs::metadata(path).is_ok_and(|m| m.permissions().mode() & 0o044 != 0) {
            console.notice(
                ctx,
                log::Level::Warn,
                format_args!(
                    "Warning: credential file {} can be read by other users; use chmod 600.",
                    path.display()
                ),
            );
        }
    }
    #[cfg(not(unix))]
    let _ = console;
    const MAX: usize = 32 * 1024;
    let bytes = ctx.read_host_file_limited(path, MAX + 3).map_err(|_| {
        CliError::auth_required(format!("Cannot read token file '{}'", path.display()))
    })?;
    if bytes.len() > MAX + 2 {
        return Err(CliError::auth_required("Credential file exceeds size limit").into());
    }
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| CliError::auth_required("Invalid credential file"))?;
    let value = text.trim_end_matches(['\r', '\n']);
    Ok(value.into())
}

fn validate_role_list(
    roles: &[String],
    catalog: &str,
    source: &str,
) -> exn::Result<Vec<String>, CliError> {
    roles
        .iter()
        .map(|role| {
            let trimmed = role.trim();
            if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
                exn::bail!(CliError::invalid_arg(format!(
                    "Invalid role name in catalog access rule '{catalog}' ({source})"
                )));
            }
            Ok(trimmed.to_owned())
        })
        .collect()
}

fn insert_catalog_rules(
    dest: &mut BTreeMap<String, goose_control::CatalogAccessRule>,
    specs: &BTreeMap<String, CatalogAccessSpec>,
    source: &str,
) -> exn::Result<(), CliError> {
    for (catalog, spec) in specs {
        let name = catalog.trim();
        if name.is_empty() || name.chars().any(char::is_control) {
            exn::bail!(CliError::invalid_arg(format!(
                "Invalid catalog name in access policy ({source})"
            )));
        }
        if dest.contains_key(name) {
            exn::bail!(CliError::invalid_arg(format!(
                "Duplicate catalog access rule for '{name}' in {source} (already defined in {source})"
            )));
        }
        let allow_roles = validate_role_list(&spec.allow_roles, name, source)?;
        let maintain_roles = match &spec.maintain_roles {
            Some(roles) => validate_role_list(roles, name, source)?,
            None => Vec::new(),
        };
        let rule = goose_control::CatalogAccessRule {
            public: spec.public,
            maintain_roles,
            // Only omission inherits the validated reader list. An explicit [] grants no writes.
            write_roles: match &spec.write_roles {
                Some(roles) => validate_role_list(roles, name, source)?,
                None => allow_roles.clone(),
            },
            allow_roles,
        };
        dest.insert(name.to_owned(), rule);
    }
    Ok(())
}

/// Loads server-owned catalog visibility and role policy inline from `[auth]` / `[auth.catalogs]`.
/// Returns `Ok(None)` when no server access policy is configured so local/dev servers stay open
/// by default.
pub fn load_access_policy(
    auth: &AuthSection,
) -> exn::Result<Option<goose_control::CatalogAccessPolicy>, CliError> {
    let mut catalogs = BTreeMap::new();
    insert_catalog_rules(&mut catalogs, &auth.catalogs, "goose.toml")?;

    if catalogs.is_empty() && auth.default_deny != Some(true) {
        return Ok(None);
    }
    Ok(Some(goose_control::CatalogAccessPolicy {
        default_deny: auth.default_deny.unwrap_or(true),
        catalogs,
    }))
}
