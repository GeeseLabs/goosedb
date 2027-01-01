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

//! Session-introspection and BI compatibility scalar function metadata and setting evaluation.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::error::FunctionError;

/// Wire-compatible server version string reported by `current_setting('server_version')`.
pub const PG_COMPAT_SERVER_VERSION: &str =
    concat!("15.0 (GooseDB ", env!("CARGO_PKG_VERSION"), ")");

/// Numeric server version string reported by `current_setting('server_version_num')`.
pub const PG_COMPAT_SERVER_VERSION_NUM: &str = "150000";

/// Descriptor for a binder-lowered SQL compatibility or syntax-macro scalar function surfaced
/// in `system.functions` and SQL function typo suggestions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompatSqlScalar {
    pub name: &'static str,
    pub min_args: usize,
    pub max_args: Option<usize>,
}

/// Standard session/BI compatibility scalar functions surfaced in `system.functions` and
/// `FuncRegistry::sql_function_names()`.
pub const COMPAT_SQL_SCALARS: &[CompatSqlScalar] = &[
    CompatSqlScalar {
        name: "ARRAY",
        min_args: 0,
        max_args: None,
    },
    CompatSqlScalar {
        name: "CURRENT_CATALOG",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "CURRENT_DATABASE",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "CURRENT_SCHEMA",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "CURRENT_SCHEMAS",
        min_args: 1,
        max_args: Some(1),
    },
    CompatSqlScalar {
        name: "CURRENT_SETTING",
        min_args: 1,
        max_args: Some(2),
    },
    CompatSqlScalar {
        name: "CURRENT_USER",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "SESSION_USER",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "USER",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "VERSION",
        min_args: 0,
        max_args: Some(0),
    },
];

/// Syntax-macro SQL functions lowered in the SQL binder (not backed by a 1:1 `ScalarFunc`
/// registry entry) and exposed via
/// [`FuncRegistry::syntax_sql_functions`](crate::FuncRegistry::syntax_sql_functions).
pub(crate) const SYNTAX_MACRO_SQL_FUNCTIONS: &[CompatSqlScalar] = &[
    CompatSqlScalar {
        name: "COUNT_IF",
        min_args: 1,
        max_args: Some(1),
    },
    CompatSqlScalar {
        name: "IF",
        min_args: 3,
        max_args: Some(3),
    },
    CompatSqlScalar {
        name: "MOD",
        min_args: 2,
        max_args: Some(2),
    },
    CompatSqlScalar {
        name: "NOW",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "CURRENT_TIMESTAMP",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "CURRENT_DATE",
        min_args: 0,
        max_args: Some(0),
    },
];

/// Returns standard BI / driver configuration parameter values synthesized from the session's
/// active schema, read-only posture, and statement timeout ceiling.
fn builtin_pg_settings(
    active_schema: &str,
    read_only: bool,
    timeout_ms: Option<u64>,
) -> Vec<(&'static str, String)> {
    let ro_flag = if read_only { "on" } else { "off" };
    let timeout = timeout_ms.map_or_else(|| "0".to_owned(), |ms| format!("{ms}ms"));
    vec![
        ("application_name", String::new()),
        ("bytea_output", "hex".to_owned()),
        ("client_encoding", "UTF8".to_owned()),
        ("DateStyle", "ISO, MDY".to_owned()),
        ("default_transaction_isolation", "read committed".to_owned()),
        ("default_transaction_read_only", ro_flag.to_owned()),
        ("extra_float_digits", "1".to_owned()),
        ("integer_datetimes", "on".to_owned()),
        ("IntervalStyle", "postgres".to_owned()),
        ("is_superuser", "off".to_owned()),
        ("lc_collate", "C".to_owned()),
        ("lc_ctype", "C".to_owned()),
        ("max_identifier_length", "63".to_owned()),
        ("max_index_keys", "32".to_owned()),
        ("search_path", active_schema.to_owned()),
        ("server_encoding", "UTF8".to_owned()),
        ("server_version", PG_COMPAT_SERVER_VERSION.to_owned()),
        (
            "server_version_num",
            PG_COMPAT_SERVER_VERSION_NUM.to_owned(),
        ),
        ("standard_conforming_strings", "on".to_owned()),
        ("statement_timeout", timeout),
        ("TimeZone", "UTC".to_owned()),
        ("transaction_isolation", "read committed".to_owned()),
        ("transaction_read_only", ro_flag.to_owned()),
    ]
}

/// Encodes the live session configuration table merged with built-in PostgreSQL-compatible
/// defaults as a self-contained `Variant` object keyed by lowercase setting name for
/// `CURRENT_SETTING`.
pub fn encode_current_settings_snapshot(
    session_settings: &[(String, String)],
    active_schema: &str,
    read_only: bool,
    timeout_ms: Option<u64>,
) -> ScalarValue {
    let mut merged: Vec<(String, String)> = Vec::with_capacity(session_settings.len() + 24);
    for (k, v) in session_settings {
        let lower = k.to_ascii_lowercase();
        if !merged.iter().any(|(existing, _)| existing == &lower) {
            merged.push((lower, v.clone()));
        }
    }
    for (k, v) in builtin_pg_settings(active_schema, read_only, timeout_ms) {
        let lower = k.to_ascii_lowercase();
        if !merged.iter().any(|(existing, _)| existing == &lower) {
            merged.push((lower, v));
        }
    }
    let mut builder = VariantBuilder::new();
    builder.begin_object();
    for (key, val) in &merged {
        builder
            .add_string(key)
            .expect("setting key fits in Variant");
        builder
            .add_string(val)
            .expect("setting value fits in Variant");
    }
    builder.end_object().expect("setting map fits in Variant");
    ScalarValue::Variant(builder.finish().expect("valid setting snapshot Variant"))
}

fn eval_current_setting_scalar(
    name: &ScalarValue,
    missing_ok: &ScalarValue,
    snapshot: &ScalarValue,
) -> exn::Result<ScalarValue, FunctionError> {
    if name.is_null() || missing_ok.is_null() || snapshot.is_null() {
        return Ok(ScalarValue::Null(DataType::Utf8));
    }
    let ScalarValue::Utf8(raw_name) = name else {
        exn::bail!(FunctionError::type_mismatch(format!(
            "CURRENT_SETTING setting name must be VARCHAR, got {}",
            name.data_type()
        )));
    };
    let ScalarValue::Boolean(allow_missing) = missing_ok else {
        exn::bail!(FunctionError::type_mismatch(format!(
            "CURRENT_SETTING missing_ok must be BOOLEAN, got {}",
            missing_ok.data_type()
        )));
    };
    let ScalarValue::Variant(settings) = snapshot else {
        exn::bail!(FunctionError::type_mismatch(format!(
            "CURRENT_SETTING settings snapshot must be VARIANT, got {}",
            snapshot.data_type()
        )));
    };
    let key = raw_name.to_ascii_lowercase();
    match settings.as_ref().get_field(&key) {
        Some(VariantRef::String(val)) => Ok(ScalarValue::Utf8(val.to_owned())),
        None if *allow_missing => Ok(ScalarValue::Null(DataType::Utf8)),
        _ => exn::bail!(FunctionError::invalid_sql(format!(
            "Unrecognized configuration parameter '{raw_name}'"
        ))),
    }
}

pub(crate) fn eval_current_setting(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    if let [
        Vector::Constant(name),
        Vector::Constant(ok),
        Vector::Constant(snapshot),
    ] = args
    {
        let value = eval_current_setting_scalar(name.value(), ok.value(), snapshot.value())?;
        return Ok(Vector::new_constant(value, len));
    }
    crate::vectorize::eval_masked_scalar(args, active, &DataType::Utf8, len, |row| {
        eval_current_setting_scalar(&row[0], &row[1], &row[2])
    })
}
