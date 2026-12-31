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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::ops::Index;
use std::sync::Arc;

use goose_io::ArrowArrayStream;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantValue;
use goose_vector::RowVector;

use crate::DataFrameError;
use crate::database::Database;
use crate::database::QueryStream;
use crate::database::Session;
use crate::database::SessionOptions;

/// Converts a native Rust value into a typed [`ScalarValue`] SQL query parameter.
pub trait IntoParam {
    /// Converts `self` into a [`ScalarValue`].
    fn into_param(self) -> ScalarValue;

    /// Returns the SQL [`DataType`] used when an `Option<Self>::None` value is bound.
    fn null_data_type() -> DataType {
        DataType::Null
    }
}

macro_rules! impl_copy_into_param {
    ($(($ty:ty, $variant:ident, $dt:ident)),+ $(,)?) => {
        $(
            impl IntoParam for $ty {
                #[inline]
                fn into_param(self) -> ScalarValue {
                    ScalarValue::$variant(self)
                }

                #[inline]
                fn null_data_type() -> DataType {
                    DataType::$dt
                }
            }

            impl IntoParam for &$ty {
                #[inline]
                fn into_param(self) -> ScalarValue {
                    ScalarValue::$variant(*self)
                }

                #[inline]
                fn null_data_type() -> DataType {
                    DataType::$dt
                }
            }
        )+
    };
}

impl_copy_into_param!(
    (bool, Boolean, Boolean),
    (i8, Int8, Int8),
    (i16, Int16, Int16),
    (i32, Int32, Int32),
    (i64, Int64, Int64),
    (u8, UInt8, UInt8),
    (u16, UInt16, UInt16),
    (u32, UInt32, UInt32),
    (u64, UInt64, UInt64),
    (f32, Float32, Float32),
    (f64, Float64, Float64),
);

impl IntoParam for &str {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Utf8(self.to_owned())
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Utf8
    }
}

impl IntoParam for String {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Utf8(self)
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Utf8
    }
}

impl IntoParam for &String {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Utf8(self.clone())
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Utf8
    }
}

impl IntoParam for Cow<'_, str> {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Utf8(self.into_owned())
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Utf8
    }
}

impl IntoParam for &[u8] {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Binary(self.to_vec())
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Binary
    }
}

impl IntoParam for Vec<u8> {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Binary(self)
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Binary
    }
}

impl IntoParam for &Vec<u8> {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Binary(self.clone())
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Binary
    }
}

impl<const N: usize> IntoParam for [u8; N] {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Binary(self.to_vec())
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Binary
    }
}

impl<const N: usize> IntoParam for &[u8; N] {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Binary(self.to_vec())
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Binary
    }
}

impl IntoParam for Cow<'_, [u8]> {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Binary(self.into_owned())
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Binary
    }
}

impl IntoParam for ScalarValue {
    #[inline]
    fn into_param(self) -> ScalarValue {
        self
    }
}

impl IntoParam for &ScalarValue {
    #[inline]
    fn into_param(self) -> ScalarValue {
        self.clone()
    }
}

impl IntoParam for VariantValue {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Variant(self)
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Variant
    }
}

impl IntoParam for &VariantValue {
    #[inline]
    fn into_param(self) -> ScalarValue {
        ScalarValue::Variant(self.clone())
    }

    #[inline]
    fn null_data_type() -> DataType {
        DataType::Variant
    }
}

impl<T: IntoParam> IntoParam for Option<T> {
    #[inline]
    fn into_param(self) -> ScalarValue {
        match self {
            Some(value) => value.into_param(),
            None => ScalarValue::Null(T::null_data_type()),
        }
    }

    #[inline]
    fn null_data_type() -> DataType {
        T::null_data_type()
    }
}

/// Converts a collection of positional (`$1`, `$2`, ...) or named (`$name`) parameters into
/// query bindings for [`Query::params`], [`Database::query_with`], and [`Session::query_with`].
pub trait IntoParams {
    /// Appends bindings to `out`, assigning sequential 1-based names to positional arguments.
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize);
}

#[inline]
fn push_positional(
    out: &mut Vec<(String, ScalarValue)>,
    next_positional: &mut usize,
    value: impl IntoParam,
) {
    let idx = *next_positional;
    *next_positional += 1;
    out.push((idx.to_string(), value.into_param()));
}

impl IntoParams for () {
    #[inline]
    fn push_into(self, _out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {}
}

macro_rules! impl_into_params_tuple {
    ($($name:ident : $ty:ident),+ $(,)?) => {
        impl<$($ty: IntoParam),+> IntoParams for ($($ty,)+) {
            fn push_into(
                self,
                out: &mut Vec<(String, ScalarValue)>,
                next_positional: &mut usize,
            ) {
                let ($($name,)+) = self;
                $(
                    push_positional(out, next_positional, $name);
                )+
            }
        }
    };
}

impl_into_params_tuple!(p0: T0);
impl_into_params_tuple!(p0: T0, p1: T1);
impl_into_params_tuple!(p0: T0, p1: T1, p2: T2);
impl_into_params_tuple!(p0: T0, p1: T1, p2: T2, p3: T3);
impl_into_params_tuple!(p0: T0, p1: T1, p2: T2, p3: T3, p4: T4);
impl_into_params_tuple!(p0: T0, p1: T1, p2: T2, p3: T3, p4: T4, p5: T5);
impl_into_params_tuple!(p0: T0, p1: T1, p2: T2, p3: T3, p4: T4, p5: T5, p6: T6);
impl_into_params_tuple!(p0: T0, p1: T1, p2: T2, p3: T3, p4: T4, p5: T5, p6: T6, p7: T7);
impl_into_params_tuple!(p0: T0, p1: T1, p2: T2, p3: T3, p4: T4, p5: T5, p6: T6, p7: T7, p8: T8);
impl_into_params_tuple!(
    p0: T0,
    p1: T1,
    p2: T2,
    p3: T3,
    p4: T4,
    p5: T5,
    p6: T6,
    p7: T7,
    p8: T8,
    p9: T9
);
impl_into_params_tuple!(
    p0: T0,
    p1: T1,
    p2: T2,
    p3: T3,
    p4: T4,
    p5: T5,
    p6: T6,
    p7: T7,
    p8: T8,
    p9: T9,
    p10: T10
);
impl_into_params_tuple!(
    p0: T0,
    p1: T1,
    p2: T2,
    p3: T3,
    p4: T4,
    p5: T5,
    p6: T6,
    p7: T7,
    p8: T8,
    p9: T9,
    p10: T10,
    p11: T11
);

impl<T: IntoParam, const N: usize> IntoParams for [T; N] {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize) {
        out.reserve(N);
        for value in self {
            push_positional(out, next_positional, value);
        }
    }
}

impl<T: IntoParam + Clone> IntoParams for &[T] {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize) {
        out.reserve(self.len());
        for value in self {
            push_positional(out, next_positional, value.clone());
        }
    }
}

impl<T: IntoParam + Clone, const N: usize> IntoParams for &[T; N] {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize) {
        self.as_slice().push_into(out, next_positional);
    }
}

impl<T: IntoParam> IntoParams for Vec<T> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize) {
        out.reserve(self.len());
        for value in self {
            push_positional(out, next_positional, value);
        }
    }
}

impl<T: IntoParam + Clone> IntoParams for &Vec<T> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize) {
        self.as_slice().push_into(out, next_positional);
    }
}

impl<V: IntoParam, const N: usize> IntoParams for [(&str, V); N] {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(N);
        for (name, value) in self {
            out.push((name.to_owned(), value.into_param()));
        }
    }
}

impl<V: IntoParam + Clone> IntoParams for &[(&str, V)] {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(self.len());
        for (name, value) in self {
            out.push(((*name).to_owned(), value.clone().into_param()));
        }
    }
}

impl<V: IntoParam + Clone, const N: usize> IntoParams for &[(&str, V); N] {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize) {
        self.as_slice().push_into(out, next_positional);
    }
}

impl<V: IntoParam> IntoParams for Vec<(&str, V)> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(self.len());
        for (name, value) in self {
            out.push((name.to_owned(), value.into_param()));
        }
    }
}

impl<V: IntoParam + Clone> IntoParams for &Vec<(&str, V)> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize) {
        self.as_slice().push_into(out, next_positional);
    }
}

impl<V: IntoParam, const N: usize> IntoParams for [(String, V); N] {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(N);
        for (name, value) in self {
            out.push((name, value.into_param()));
        }
    }
}

impl<V: IntoParam + Clone> IntoParams for &[(String, V)] {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(self.len());
        for (name, value) in self {
            out.push((name.clone(), value.clone().into_param()));
        }
    }
}

impl<V: IntoParam + Clone, const N: usize> IntoParams for &[(String, V); N] {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize) {
        self.as_slice().push_into(out, next_positional);
    }
}

impl<V: IntoParam> IntoParams for Vec<(String, V)> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(self.len());
        for (name, value) in self {
            out.push((name, value.into_param()));
        }
    }
}

impl<V: IntoParam + Clone> IntoParams for &Vec<(String, V)> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, next_positional: &mut usize) {
        self.as_slice().push_into(out, next_positional);
    }
}

impl<V: IntoParam, S: BuildHasher> IntoParams for HashMap<String, V, S> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(self.len());
        for (name, value) in self {
            out.push((name, value.into_param()));
        }
    }
}

impl<V: IntoParam, S: BuildHasher> IntoParams for HashMap<&str, V, S> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(self.len());
        for (name, value) in self {
            out.push((name.to_owned(), value.into_param()));
        }
    }
}

impl<V: IntoParam> IntoParams for BTreeMap<String, V> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(self.len());
        for (name, value) in self {
            out.push((name, value.into_param()));
        }
    }
}

impl<V: IntoParam> IntoParams for BTreeMap<&str, V> {
    fn push_into(self, out: &mut Vec<(String, ScalarValue)>, _next_positional: &mut usize) {
        out.reserve(self.len());
        for (name, value) in self {
            out.push((name.to_owned(), value.into_param()));
        }
    }
}

/// Extracts a strongly typed Rust value from a [`ScalarValue`].
///
/// Conversions match the exact logical SQL type without lossy implicit casts. Wrap the target
/// type in `Option<T>` to decode SQL `NULL` values as `None`.
pub trait FromScalar: Sized {
    /// Extracts `Self` from a borrowed [`ScalarValue`].
    fn from_scalar(value: &ScalarValue) -> exn::Result<Self, DataFrameError>;

    /// Extracts `Self` from an owned [`ScalarValue`], avoiding clones where possible.
    fn from_scalar_owned(value: ScalarValue) -> exn::Result<Self, DataFrameError> {
        Self::from_scalar(&value)
    }
}

fn scalar_type_mismatch(expected: &str, value: &ScalarValue) -> exn::Exn<DataFrameError> {
    let message = if value.is_null() {
        format!(
            "Cannot extract non-optional {expected} from NULL ({})",
            value.data_type()
        )
    } else {
        format!("Expected {expected}, got {}", value.data_type())
    };
    exn::Exn::new(DataFrameError::new(ErrorCode::TypeMismatch, message))
}

macro_rules! impl_copy_from_scalar {
    ($(($ty:ty, $variant:ident, $label:literal)),+ $(,)?) => {
        $(
            impl FromScalar for $ty {
                #[inline]
                fn from_scalar(value: &ScalarValue) -> exn::Result<Self, DataFrameError> {
                    match value {
                        ScalarValue::$variant(v) => Ok(*v),
                        other => Err(scalar_type_mismatch($label, other)),
                    }
                }
            }
        )+
    };
}

impl_copy_from_scalar!(
    (bool, Boolean, "Boolean"),
    (i8, Int8, "Int8"),
    (i16, Int16, "Int16"),
    (i32, Int32, "Int32"),
    (i64, Int64, "Int64"),
    (u8, UInt8, "UInt8"),
    (u16, UInt16, "UInt16"),
    (u32, UInt32, "UInt32"),
    (u64, UInt64, "UInt64"),
    (f32, Float32, "Float32"),
    (f64, Float64, "Float64"),
);

impl FromScalar for String {
    #[inline]
    fn from_scalar(value: &ScalarValue) -> exn::Result<Self, DataFrameError> {
        match value {
            ScalarValue::Utf8(s) => Ok(s.clone()),
            other => Err(scalar_type_mismatch("Utf8", other)),
        }
    }

    #[inline]
    fn from_scalar_owned(value: ScalarValue) -> exn::Result<Self, DataFrameError> {
        match value {
            ScalarValue::Utf8(s) => Ok(s),
            other => Err(scalar_type_mismatch("Utf8", &other)),
        }
    }
}

impl FromScalar for Vec<u8> {
    #[inline]
    fn from_scalar(value: &ScalarValue) -> exn::Result<Self, DataFrameError> {
        match value {
            ScalarValue::Binary(bytes) => Ok(bytes.clone()),
            other => Err(scalar_type_mismatch("Binary", other)),
        }
    }

    #[inline]
    fn from_scalar_owned(value: ScalarValue) -> exn::Result<Self, DataFrameError> {
        match value {
            ScalarValue::Binary(bytes) => Ok(bytes),
            other => Err(scalar_type_mismatch("Binary", &other)),
        }
    }
}

impl FromScalar for VariantValue {
    #[inline]
    fn from_scalar(value: &ScalarValue) -> exn::Result<Self, DataFrameError> {
        match value {
            ScalarValue::Variant(variant) => Ok(variant.clone()),
            other => Err(scalar_type_mismatch("Variant", other)),
        }
    }

    #[inline]
    fn from_scalar_owned(value: ScalarValue) -> exn::Result<Self, DataFrameError> {
        match value {
            ScalarValue::Variant(variant) => Ok(variant),
            other => Err(scalar_type_mismatch("Variant", &other)),
        }
    }
}

impl FromScalar for ScalarValue {
    #[inline]
    fn from_scalar(value: &ScalarValue) -> exn::Result<Self, DataFrameError> {
        Ok(value.clone())
    }

    #[inline]
    fn from_scalar_owned(value: ScalarValue) -> exn::Result<Self, DataFrameError> {
        Ok(value)
    }
}

impl<T: FromScalar> FromScalar for Option<T> {
    #[inline]
    fn from_scalar(value: &ScalarValue) -> exn::Result<Self, DataFrameError> {
        if value.is_null() {
            Ok(None)
        } else {
            T::from_scalar(value).map(Some)
        }
    }

    #[inline]
    fn from_scalar_owned(value: ScalarValue) -> exn::Result<Self, DataFrameError> {
        if value.is_null() {
            Ok(None)
        } else {
            T::from_scalar_owned(value).map(Some)
        }
    }
}

/// Indexes a column inside a [`Row`] by 0-based position (`usize`) or column name (`&str`).
///
/// Column-name lookup uses [`Schema::index_of`] and resolves the first matching column name.
pub trait RowIndex {
    /// Resolves this selector to a 0-based column position in `schema`.
    fn resolve(&self, schema: &Schema) -> exn::Result<usize, DataFrameError>;
}

impl RowIndex for usize {
    #[inline]
    fn resolve(&self, schema: &Schema) -> exn::Result<usize, DataFrameError> {
        if *self < schema.len() {
            Ok(*self)
        } else {
            exn::bail!(DataFrameError::new(
                ErrorCode::InvalidRequest,
                format!(
                    "Column index {} out of bounds for row with {} column(s)",
                    self,
                    schema.len()
                )
            ))
        }
    }
}

impl RowIndex for &str {
    #[inline]
    fn resolve(&self, schema: &Schema) -> exn::Result<usize, DataFrameError> {
        schema.index_of(self).ok_or_else(|| {
            exn::Exn::new(DataFrameError::new(
                ErrorCode::InvalidRequest,
                format!("Column '{self}' not found in row"),
            ))
        })
    }
}

impl RowIndex for &String {
    #[inline]
    fn resolve(&self, schema: &Schema) -> exn::Result<usize, DataFrameError> {
        self.as_str().resolve(schema)
    }
}

/// A materialized row returned by [`QueryStream::collect_rows`], [`QueryStream::first_row`], or
/// [`QueryStream::one`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    schema: Arc<Schema>,
    values: Vec<ScalarValue>,
}

impl Row {
    pub(crate) fn new(schema: Arc<Schema>, values: Vec<ScalarValue>) -> Self {
        Self { schema, values }
    }

    /// Returns the number of columns in this row.
    #[inline]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns `true` if this row has zero columns.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Returns the result [`Schema`] for this row.
    #[inline]
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Returns the raw [`ScalarValue`] slice for this row.
    #[inline]
    pub fn values(&self) -> &[ScalarValue] {
        &self.values
    }

    /// Consumes this row and returns its owned [`ScalarValue`] vector.
    #[inline]
    pub fn into_values(self) -> Vec<ScalarValue> {
        self.values
    }

    /// Extracts a typed value from the column selected by 0-based index or column name.
    pub fn get<T: FromScalar>(&self, index: impl RowIndex) -> exn::Result<T, DataFrameError> {
        let pos = index.resolve(&self.schema)?;
        T::from_scalar(&self.values[pos])
    }

    /// Returns a reference to the raw [`ScalarValue`] selected by 0-based index or column name.
    pub fn value(&self, index: impl RowIndex) -> exn::Result<&ScalarValue, DataFrameError> {
        let pos = index.resolve(&self.schema)?;
        Ok(&self.values[pos])
    }

    /// Reports whether the column selected by 0-based index or column name is SQL `NULL`.
    pub fn is_null(&self, index: impl RowIndex) -> exn::Result<bool, DataFrameError> {
        Ok(self.value(index)?.is_null())
    }
}

impl Index<usize> for Row {
    type Output = ScalarValue;

    #[inline]
    fn index(&self, index: usize) -> &Self::Output {
        &self.values[index]
    }
}

enum QueryTarget<'a> {
    Database(&'a Arc<Database>),
    Session(&'a Session),
}

/// Fluent SQL query builder supporting native Rust parameter binding and result collection.
///
/// Created by [`Database::sql`] or [`Session::sql`]. Parameters may be bound by name via
/// [`Query::bind`], positionally via [`Query::param`], or in bulk via [`Query::params`].
#[must_use = "queries are lazy and do nothing until executed"]
pub struct Query<'a> {
    target: QueryTarget<'a>,
    sql: &'a str,
    params: Vec<(String, ScalarValue)>,
    next_positional: usize,
}

impl<'a> Query<'a> {
    pub(crate) fn for_database(db: &'a Arc<Database>, sql: &'a str) -> Self {
        Self {
            target: QueryTarget::Database(db),
            sql,
            params: Vec::new(),
            next_positional: 1,
        }
    }

    pub(crate) fn for_session(session: &'a Session, sql: &'a str) -> Self {
        Self {
            target: QueryTarget::Session(session),
            sql,
            params: Vec::new(),
            next_positional: 1,
        }
    }

    /// Binds a named SQL parameter (`$name`) from any native Rust type implementing [`IntoParam`].
    pub fn bind(mut self, name: impl Into<String>, value: impl IntoParam) -> Self {
        self.params.push((name.into(), value.into_param()));
        self
    }

    /// Binds the next 1-based positional SQL parameter (`$1`, `$2`, ...) from any [`IntoParam`].
    pub fn param(mut self, value: impl IntoParam) -> Self {
        push_positional(&mut self.params, &mut self.next_positional, value);
        self
    }

    /// Appends a collection of positional or named parameters via [`IntoParams`].
    pub fn params(mut self, params: impl IntoParams) -> Self {
        params.push_into(&mut self.params, &mut self.next_positional);
        self
    }

    /// Executes the query and returns a pull-based [`QueryStream`].
    pub fn execute(self) -> exn::Result<QueryStream, DataFrameError> {
        match self.target {
            QueryTarget::Database(db) => db
                .session(SessionOptions::default())?
                .query_with_owned_params(self.sql, &self.params),
            QueryTarget::Session(session) => {
                session.query_with_owned_params(self.sql, &self.params)
            }
        }
    }

    /// Executes the query and collects all result batches within the session memory budget.
    pub fn collect_batches(self) -> exn::Result<Vec<RowVector>, DataFrameError> {
        self.execute()?.collect_batches()
    }

    /// Executes the query and materializes all active rows as [`Row`] values.
    pub fn collect_rows(self) -> exn::Result<Vec<Row>, DataFrameError> {
        self.execute()?.collect_rows()
    }

    /// Executes the query and returns the first active row, or `None` when empty.
    pub fn first_row(self) -> exn::Result<Option<Row>, DataFrameError> {
        self.execute()?.first_row()
    }

    /// Executes the query and returns the single active row, failing if zero or more than one row
    /// is produced.
    pub fn one(self) -> exn::Result<Row, DataFrameError> {
        self.execute()?.one()
    }

    /// Executes the query and extracts a single scalar value from a 1-row, 1-column result.
    pub fn scalar<T: FromScalar>(self) -> exn::Result<T, DataFrameError> {
        self.execute()?.scalar()
    }

    /// Executes the query and exports the result as an Arrow C Stream.
    pub fn into_arrow_c_stream(self) -> exn::Result<ArrowArrayStream, DataFrameError> {
        self.execute()?.into_arrow_c_stream()
    }
}

impl QueryStream {
    /// Drains all remaining batches within the query memory budget.
    pub fn collect_batches(self) -> exn::Result<Vec<RowVector>, DataFrameError> {
        self.collect_with_profile().map(|(batches, _)| batches)
    }

    /// Drains all remaining active rows into materialized [`Row`] values.
    pub fn collect_rows(mut self) -> exn::Result<Vec<Row>, DataFrameError> {
        let schema = Arc::new(self.schema().clone());
        let mut rows = Vec::new();
        while let Some(batch) = self.next_batch()? {
            let active = batch.active_rows();
            if active == 0 {
                continue;
            }
            rows.reserve(active);
            for row_idx in batch.active_indices() {
                rows.push(Row::new(Arc::clone(&schema), batch.get_row(row_idx)));
            }
        }
        Ok(rows)
    }

    /// Returns the first remaining active row from the stream, or `None` if no active rows remain.
    pub fn first_row(mut self) -> exn::Result<Option<Row>, DataFrameError> {
        let schema = Arc::new(self.schema().clone());
        while let Some(batch) = self.next_batch()? {
            if let Some(row_idx) = batch.active_indices().next() {
                return Ok(Some(Row::new(schema, batch.get_row(row_idx))));
            }
        }
        Ok(None)
    }

    /// Consumes the stream and returns the single active row, failing if zero or more than one row
    /// is produced.
    pub fn one(mut self) -> exn::Result<Row, DataFrameError> {
        let schema = Arc::new(self.schema().clone());
        let mut found: Option<Row> = None;
        while let Some(batch) = self.next_batch()? {
            let mut indices = batch.active_indices();
            if found.is_none() {
                let Some(first_idx) = indices.next() else {
                    continue;
                };
                found = Some(Row::new(Arc::clone(&schema), batch.get_row(first_idx)));
            }
            if indices.next().is_some() {
                exn::bail!(DataFrameError::new(
                    ErrorCode::InvalidRequest,
                    "Expected exactly 1 row, got more than 1"
                ));
            }
        }
        found.ok_or_else(|| {
            exn::Exn::new(DataFrameError::new(
                ErrorCode::InvalidRequest,
                "Expected exactly 1 row, got 0",
            ))
        })
    }

    /// Consumes the stream and extracts a single scalar value from a 1-row, 1-column result.
    pub fn scalar<T: FromScalar>(self) -> exn::Result<T, DataFrameError> {
        let row = self.one()?;
        if row.len() != 1 {
            exn::bail!(DataFrameError::new(
                ErrorCode::InvalidRequest,
                format!(
                    "Expected exactly 1 column for scalar result, got {}",
                    row.len()
                )
            ));
        }
        let value = row
            .into_values()
            .into_iter()
            .next()
            .expect("row length checked to be 1");
        T::from_scalar_owned(value)
    }
}
