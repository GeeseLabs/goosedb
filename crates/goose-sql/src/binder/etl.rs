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

mod copy;
mod ddl;
mod dml;
mod options;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::SinkFormat;
use goose_ir::cast;
use goose_ir::plan::IcebergTemporalType;

use crate::binder::SqlBinder;
use crate::binder::expr::bind_data_type;
use crate::error::SqlError;
use crate::syntax::ast;

impl SqlBinder<'_> {
    pub(crate) fn validate_registered_format(
        &self,
        format: &SinkFormat,
    ) -> exn::Result<(), SqlError> {
        if let Some(driver) = format
            .custom_driver()
            .filter(|driver| !self.provider.has_custom_format(driver))
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "Unregistered format driver '{driver}'"
            )));
        }
        Ok(())
    }
}

/// The execution type of a declared column and the Iceberg type it stands for, if ambiguous.
pub(crate) fn bind_column_type(
    ty: &ast::DataType,
) -> exn::Result<(DataType, Option<IcebergTemporalType>), SqlError> {
    let data_type = if ty.name == "TIME"
        && matches!(ty.precision, None | Some(6))
        && ty.time_zone != Some(true)
    {
        DataType::Int64
    } else {
        bind_data_type(ty)?
    };
    Ok((data_type, temporal_type(ty)))
}

fn temporal_type(ty: &ast::DataType) -> Option<IcebergTemporalType> {
    match ty.name.as_str() {
        "TIME" => Some(IcebergTemporalType::Time),
        "TIMESTAMPTZ" => Some(IcebergTemporalType::Timestamptz),
        "TIMESTAMP" if ty.time_zone == Some(true) => Some(IcebergTemporalType::Timestamptz),
        "TIMESTAMP" => Some(IcebergTemporalType::Timestamp),
        _ => None,
    }
}

fn align_expr_to_field(expr: Expr, target: &Field) -> exn::Result<Expr, SqlError> {
    let src = expr.get_type();
    let dst = &target.data_type;
    if src == *dst {
        return Ok(expr);
    }
    if !goose_ir::is_cast_supported(&src, dst) {
        exn::bail!(SqlError::type_mismatch(format!(
            "Unsupported cast from {src} to {dst} for column '{}'",
            target.name
        )));
    }
    Ok(cast(expr, dst.clone()))
}

fn lookup_catalog_name<T>(
    name: &str,
    folded: &str,
    lookup: impl Fn(&str) -> exn::Result<Option<T>, SqlError>,
) -> exn::Result<Option<(String, T)>, SqlError> {
    if let Some(found) = lookup(name)? {
        return Ok(Some((name.to_owned(), found)));
    }
    if folded == name {
        return Ok(None);
    }
    Ok(lookup(folded)?.map(|found| (folded.to_owned(), found)))
}
