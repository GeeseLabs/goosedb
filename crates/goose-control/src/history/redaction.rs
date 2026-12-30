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

use std::io;

use serde_json::Value;

use crate::history::QueryRecord;

pub(crate) fn for_disk(record: &QueryRecord) -> io::Result<Value> {
    // Redaction must never map distinct tenants or cursors to one placeholder.
    if !crate::jobs::is_valid_job_id(&record.query_id)
        || goose_ir::TenantTag::new(&record.tenant_id, record.tenant_weight).is_err()
        || record.tenant_id.contains("://")
    {
        return Err(io::Error::other("Invalid query history identity"));
    }
    let mut value = serde_json::to_value(record)?;
    // Scheduling weight is omitted from public responses.
    value["tenant_weight"] = record.tenant_weight.into();
    for (key, field) in value.as_object_mut().unwrap() {
        if !matches!(key.as_str(), "tenant_id" | "query_id") {
            redact(field);
        }
    }
    Ok(value)
}

fn sensitive(text: &str) -> bool {
    let lower = text.to_ascii_lowercase().replace(['-', '_'], "");
    [
        "password",
        "secret",
        "token",
        "credential",
        "accesskey",
        "apikey",
        "privatekey",
        "accountkey",
    ]
    .iter()
    .any(|key| lower.contains(key))
}

pub(crate) fn redact_log_preview(text: &str, max_bytes: usize) -> String {
    let mut safe = goose_io::opendal_store::redact_storage_error(text);
    if sensitive(&safe) {
        return "[redacted]".to_owned();
    }
    safe.truncate(safe.floor_char_boundary(max_bytes));
    safe
}

// Cover plans, errors, sink details and arbitrary nested profile metadata too.
fn redact(value: &mut Value) {
    match value {
        Value::String(text) => {
            *text = goose_io::opendal_store::redact_storage_error(text);
            if sensitive(text) {
                *text = "[redacted]".into();
            }
        }
        Value::Array(items) => items.iter_mut().for_each(redact),
        Value::Object(fields) => fields.retain(|key, field| {
            if sensitive(key) || key.contains("://") {
                return false;
            }
            redact(field);
            true
        }),
        _ => {}
    }
}
