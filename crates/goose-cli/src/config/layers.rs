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

//! Four-layer `goose.toml` resolution: defaults < user `goose.toml` < `--config` < env/CLI.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::GlobalContext;
use toml::Table;
use toml::Value;

use crate::cli::ConfigFiles;
use crate::config::ServerConfigFile;
use crate::config::non_empty_env_in;
use crate::config::resolve_config_path;
use crate::error::CliError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Layer {
    User,
    Explicit,
}

impl Layer {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Explicit => "explicit",
        }
    }
}

pub struct Settings {
    pub file: ServerConfigFile,
    sources: BTreeMap<(String, String), Layer>,
}

impl Settings {
    pub fn source(&self, section: &str, key: &str) -> Option<Layer> {
        self.sources
            .get(&(section.to_owned(), key.to_owned()))
            .copied()
    }

    // Bridge for `copy.rs` until `copy.rs` threads an explicit `GlobalContext`.
    pub(crate) fn load(flags: &ConfigFiles, server: bool) -> exn::Result<Self, CliError> {
        Self::load_in(GlobalContext::global(), flags, server)
    }

    pub fn load_in(
        ctx: &GlobalContext,
        flags: &ConfigFiles,
        server: bool,
    ) -> exn::Result<Self, CliError> {
        let mut paths = Vec::new();
        let disabled = flags.no_config
            || crate::config::parse_bool_env(
                ctx,
                "GOOSE_NO_CONFIG",
                false,
                "GOOSE_NO_CONFIG must be 0, 1, false or true",
            )?
            .unwrap_or(false);
        if !disabled {
            let user = non_empty_env_in(ctx, "XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .filter(|p| p.is_absolute())
                .or_else(|| ctx.home_dir().map(|p| p.join(".config")));
            if let Some(user) = user {
                paths.push((Layer::User, user.join("goose/goose.toml")));
            }
        }
        let explicit = flags
            .config
            .clone()
            .or_else(|| {
                server
                    .then(|| non_empty_env_in(ctx, "GOOSE_SERVER_CONFIG"))
                    .flatten()
                    .map(PathBuf::from)
            })
            .or_else(|| non_empty_env_in(ctx, "GOOSE_CONFIG").map(PathBuf::from));
        if let Some(path) = explicit {
            paths.push((Layer::Explicit, path));
        }
        Self::from_paths(ctx, paths)
    }

    pub fn from_paths(
        ctx: &GlobalContext,
        paths: Vec<(Layer, PathBuf)>,
    ) -> exn::Result<Self, CliError> {
        let mut merged = BTreeMap::<String, Table>::new();
        let mut auth_locations = BTreeMap::new();
        let mut sources = BTreeMap::new();
        for (layer, path) in paths {
            let text = match ctx.read_host_to_string(&path) {
                Ok(text) => text,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && layer != Layer::Explicit => {
                    continue;
                }
                Err(e) => exn::bail!(CliError::invalid_arg(format!(
                    "Cannot read configuration {}: {e}",
                    path.display()
                ))),
            };
            let (mut table, _parsed) = crate::config::diagnostic::parse(&text, &path)?;
            let base = path.parent().unwrap_or(Path::new("."));
            for (section, fields) in &mut table {
                let fields = fields.as_table_mut().ok_or_else(|| {
                    CliError::invalid_arg(format!("{}: {section} must be a table", path.display()))
                })?;
                let target = merged.entry(section.clone()).or_default();
                for (name, value) in fields {
                    if section == "auth" && matches!(name.as_str(), "token" | "token_file") {
                        auth_locations.insert(
                            name.clone(),
                            crate::config::diagnostic::field_location(&text, &path, section, name),
                        );
                    }
                    if (section == "auth"
                        && matches!(
                            name.as_str(),
                            "token_file" | "cluster_token_file" | "hmac_secret_file"
                        ))
                        || (section == "client" && name == "history_file")
                    {
                        qualify(ctx, value, base)?;
                    } else if section == "auth" && name == "cluster_token_files" {
                        let files = value.as_array_mut().ok_or_else(|| {
                            CliError::invalid_arg("Expected cluster token file paths")
                        })?;
                        for path in files {
                            qualify(ctx, path, base)?;
                        }
                    } else if section == "connection" {
                        if let Some(file) = value.get_mut("token_file") {
                            qualify(ctx, file, base)?;
                        }
                    } else if matches!(section.as_str(), "client" | "server")
                        && name == "workspace"
                        && let Some(workspace) = value.as_str().filter(|s| {
                            !goose_io::is_remote_uri(s)
                                && !s.to_ascii_lowercase().starts_with("file://")
                        })
                    {
                        *value = Value::String(base.join(workspace).to_string_lossy().into_owned());
                    }
                    if section == "auth"
                        && name == "catalogs"
                        && let Some(incoming) = value.as_table()
                    {
                        let existing = target
                            .entry(name.clone())
                            .or_insert_with(|| Value::Table(Table::new()));
                        if let Some(dest) = existing.as_table_mut() {
                            for (catalog, rule) in incoming {
                                dest.insert(catalog.clone(), rule.clone());
                            }
                        } else {
                            *existing = value.clone();
                        }
                    } else {
                        // A named connection is a single value, including its credential path.
                        target.insert(name.clone(), value.clone());
                    }
                    sources.insert((section.clone(), name.clone()), layer);
                }
            }
        }
        let table: Table = merged
            .into_iter()
            .map(|(section, fields)| (section, Value::Table(fields)))
            .collect();
        let file: ServerConfigFile = table
            .try_into()
            .map_err(|_| CliError::invalid_arg("Invalid merged configuration"))?;
        if file.auth.token.is_some() && file.auth.token_file.is_some() {
            exn::bail!(CliError::invalid_arg(format!(
                "{}: auth.token conflicts with {}: auth.token_file",
                auth_locations["token"], auth_locations["token_file"]
            )));
        }
        if file.auth.token.is_some()
            && sources.get(&("auth".into(), "token".into())) != Some(&Layer::Explicit)
        {
            exn::bail!(CliError::invalid_arg(format!(
                "{}: auth.token requires an explicit server configuration; use token_file in user goose.toml",
                auth_locations["token"]
            )));
        }
        Ok(Self { file, sources })
    }
}

fn qualify(ctx: &GlobalContext, value: &mut Value, base: &Path) -> exn::Result<(), CliError> {
    let path = value
        .as_str()
        .ok_or_else(|| CliError::invalid_arg("Expected a file path"))?;
    *value = Value::String(
        resolve_config_path(ctx, Path::new(path), base)?
            .to_string_lossy()
            .into_owned(),
    );
    Ok(())
}
