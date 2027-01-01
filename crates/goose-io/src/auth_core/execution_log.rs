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

//! Structured daemon event payloads. Embedded callers do no work unless this target is enabled.
use serde_json::Value;
use serde_json::json;

pub const TARGET: &str = "goose_execution";

pub fn enabled() -> bool {
    log::log_enabled!(target: TARGET, log::Level::Info)
}

pub fn event(name: &str, fields: impl FnOnce() -> Value) {
    write(log::Level::Info, name, fields);
}

pub fn event_for_host(host: &goose_ir::GlobalContext, name: &str, fields: impl FnOnce() -> Value) {
    write_for_host(host, log::Level::Info, name, fields);
}

pub fn warning(name: &str, fields: impl FnOnce() -> Value) {
    write(log::Level::Warn, name, fields);
}

pub fn warning_for_host(
    host: &goose_ir::GlobalContext,
    name: &str,
    fields: impl FnOnce() -> Value,
) {
    write_for_host(host, log::Level::Warn, name, fields);
}

pub fn warn_message(name: &str, message: &str) {
    log::warn!("{name}: {message}");
}

fn write(level: log::Level, name: &str, fields: impl FnOnce() -> Value) {
    if !log::log_enabled!(target: TARGET, level) {
        return;
    }
    write_for_host(&crate::object_store::default_host(), level, name, fields);
}

fn write_for_host(
    host: &goose_ir::GlobalContext,
    level: log::Level,
    name: &str,
    fields: impl FnOnce() -> Value,
) {
    if !log::log_enabled!(target: TARGET, level) {
        return;
    }
    let mut record = fields();
    let object = record.as_object_mut().expect("execution event fields");
    object.insert("level".into(), json!(level.as_str()));
    object.insert("event".into(), json!(name));
    object.insert(
        "timestamp_ms".into(),
        json!(
            host.now_system_time()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64
        ),
    );
    for key in ["job_id", "stage", "fragment", "attempt", "worker_id"] {
        object.entry(key).or_insert(Value::Null);
    }
    log::log!(target: TARGET, level, "{record}");
}

/// Extract only the numeric OS error from an opaque RPC error string.
pub fn os_errno(message: &str) -> Option<i32> {
    message
        .rsplit_once("(os error ")?
        .1
        .split_once(')')?
        .0
        .parse()
        .ok()
}

pub(crate) fn resource_error(category: &str, operation: &str, error: &std::io::Error) {
    warning("resource_error", || {
        json!({"file_category":category, "operation":operation,
        "errno":error.raw_os_error(), "pid":std::process::id()})
    });
}
