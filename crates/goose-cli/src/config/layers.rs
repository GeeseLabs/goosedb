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

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::GlobalContext;
use toml::Table;
use toml::Value;

use super::ServerConfigFile;
use super::non_empty_env;
use super::resolve_config_path;
use crate::cli::ConfigFiles;
use crate::error::CliError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Layer {
    System,
    User,
    Project,
    Explicit,
}

impl Layer {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Project => "project",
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

    pub fn load(flags: &ConfigFiles, server: bool) -> exn::Result<Self, CliError> {
        let mut paths = Vec::new();
        let disabled = flags.no_config
            || match non_empty_env("GOOSE_NO_CONFIG")
                .map(|v| v.to_ascii_lowercase())
                .as_deref()
            {
                None | Some("0" | "false") => false,
                Some("1" | "true") => true,
                _ => exn::bail!(CliError::invalid_arg(
                    "GOOSE_NO_CONFIG must be 0, 1, false or true"
                )),
            };
        if !disabled {
            paths.push((Layer::System, PathBuf::from("/etc/goose/config.toml")));
            let user = non_empty_env("XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .filter(|p| p.is_absolute())
                .or_else(|| {
                    GlobalContext::current()
                        .home_dir()
                        .map(|p| p.join(".config"))
                });
            if let Some(user) = user {
                paths.push((Layer::User, user.join("goose/config.toml")));
            }
            if !server {
                paths.push((Layer::Project, PathBuf::from("goose.toml")));
            }
        }
        let explicit = flags
            .config
            .clone()
            .or_else(|| {
                server
                    .then(|| non_empty_env("GOOSE_SERVER_CONFIG"))
                    .flatten()
                    .map(PathBuf::from)
            })
            .or_else(|| non_empty_env("GOOSE_CONFIG").map(PathBuf::from));
        if let Some(path) = explicit {
            paths.push((Layer::Explicit, path));
        }
        Self::from_paths(paths)
    }

    pub(super) fn from_paths(paths: Vec<(Layer, PathBuf)>) -> exn::Result<Self, CliError> {
        let mut merged = BTreeMap::<String, Table>::new();
        let mut auth_locations = BTreeMap::new();
        let mut sources = BTreeMap::new();
        for (layer, path) in paths {
            let text = match GlobalContext::current().read_host_to_string(&path) {
                Ok(text) => text,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && layer != Layer::Explicit => {
                    continue;
                }
                Err(e) => exn::bail!(CliError::invalid_arg(format!(
                    "Cannot read configuration {}: {e}",
                    path.display()
                ))),
            };
            let (mut table, parsed) = super::diagnostic::parse(&text, &path)?;
            if layer == Layer::Project {
                if table.contains_key("auth")
                    || table.contains_key("access")
                    || table.contains_key("pool")
                    || table.contains_key("server")
                    || parsed.connection.values().any(|c| c.token_file.is_some())
                    || parsed.client.warehouse.is_some()
                    || parsed.client.workspace.is_some()
                    || parsed.client.scratch_dir.is_some()
                    || parsed.cache.cache_dir.is_some()
                    || parsed.repl.history_file.is_some()
                {
                    exn::bail!(CliError::invalid_arg(
                        "Implicit project config permits client settings, anonymous connections, execution settings and cache limits. Use --config to trust other settings."
                    ));
                }
                for name in parsed.connection.keys() {
                    if merged
                        .get("connection")
                        .and_then(|v| v.get(name))
                        .and_then(|v| v.get("token_file"))
                        .is_some()
                    {
                        exn::bail!(CliError::invalid_arg(format!(
                            "Project config cannot redefine authenticated connection '{name}'"
                        )));
                    }
                }
            }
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
                            super::diagnostic::field_location(&text, &path, section, name),
                        );
                    }
                    if (section == "auth"
                        && matches!(
                            name.as_str(),
                            "token_file" | "cluster_token_file" | "hmac_secret_file"
                        ))
                        || (section == "access" && name == "policies_dir")
                        || (section == "repl" && name == "history_file")
                    {
                        qualify(value, base)?;
                    } else if section == "auth" && name == "cluster_token_files" {
                        let files = value.as_array_mut().ok_or_else(|| {
                            CliError::invalid_arg("Expected cluster token file paths")
                        })?;
                        for path in files {
                            qualify(path, base)?;
                        }
                    } else if section == "connection" {
                        if let Some(file) = value.get_mut("token_file") {
                            qualify(file, base)?;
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
                    if section == "access"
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
                "{}: auth.token requires an explicit server configuration; use token_file in implicit TOML files",
                auth_locations["token"]
            )));
        }
        Ok(Self { file, sources })
    }
}

fn qualify(value: &mut Value, base: &Path) -> exn::Result<(), CliError> {
    let path = value
        .as_str()
        .ok_or_else(|| CliError::invalid_arg("Expected a file path"))?;
    *value = Value::String(
        resolve_config_path(Path::new(path), base)?
            .to_string_lossy()
            .into_owned(),
    );
    Ok(())
}
