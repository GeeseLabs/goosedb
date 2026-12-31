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

//! Startup-loaded scalar extensions. Binding captures constants once. Restoration
//! must be total for arbitrary payload bytes and is the sole source of call facts.
use std::collections::BTreeMap;
use std::sync::Arc;

use goose_ir::{
    DataType, ErrorCode, Expr, ExternalScalarRef, Fallibility, ScalarFunc, ScalarValue, Volatility,
};
pub use goose_ir::{FunctionId, NullHandling};
use goose_vector::{QueryDeadline, Vector};

use crate::{FuncRegistry, FunctionError};

/// The coordinator supplies the original argument types. Only the engine can insert casts.
pub struct ResolveRequest<'a> {
    pub argument_types: &'a [DataType],
    args: &'a [Expr],
}

impl ResolveRequest<'_> {
    fn accepts(&self, targets: &[DataType]) -> bool {
        targets.len() == self.args.len()
            && self.args.iter().zip(targets).all(|(expr, ty)| {
                let from = expr.get_type();
                from == *ty
                    || from == DataType::Null
                    || from.widens_to(ty)
                    || crate::check::try_coerce_literal(expr, ty).is_some()
            })
    }
}

#[derive(Clone, Debug)]
pub struct ResolvedSignature {
    pub argument_types: Vec<DataType>,
}

/// Register immutable semantics at startup. Only bind may capture SQL constants.
/// Restore validates arbitrary payloads and normalized types and derives all facts.
pub trait ScalarUdf: Send + Sync + 'static {
    fn id(&self) -> FunctionId;

    /// Supply fixed overloads or implement resolve for parameterized types.
    fn signatures(&self) -> &[ResolvedSignature] {
        &[]
    }

    fn resolve(&self, req: &ResolveRequest<'_>) -> Result<ResolvedSignature, UdfError> {
        let signatures = self.signatures();
        if let Some(exact) = signatures
            .iter()
            .find(|s| s.argument_types == req.argument_types)
        {
            return Ok(exact.clone());
        }
        let mut candidates = signatures.iter().filter(|s| req.accepts(&s.argument_types));
        if let Some(sig) = candidates.next()
            && candidates.next().is_none()
        {
            return Ok(sig.clone());
        }
        Err(UdfValueError::InvalidCast(format!(
            "No unique signature for {}({:?})",
            self.id(),
            req.argument_types
        ))
        .into())
    }

    fn bind(&self, args: &[UdfArg]) -> Result<Vec<u8>, UdfError>;
    fn restore(
        &self,
        arg_types: &[DataType],
        payload: &[u8],
    ) -> Result<(UdfFacts, Arc<dyn BoundUdf>), UdfError>;
}

pub trait BoundUdf: Send + Sync {
    fn create_state(&self, context: &DriverContext) -> Result<Box<dyn UdfState>, UdfError>;
}

/// Mutable scratch is driver-local. Observable invocation state requires Volatile.
pub trait UdfState: Send {
    fn invoke(
        &mut self,
        batch: &ScalarBatch<'_>,
        context: &EvalContext<'_>,
    ) -> Result<Vector, UdfError>;
}

/// Dense, flat inputs in active-row order. Zero-argument calls still have a row count.
pub struct ScalarBatch<'a> {
    args: &'a [Vector],
    rows: usize,
}

impl<'a> ScalarBatch<'a> {
    #[doc(hidden)]
    pub fn new(args: &'a [Vector], rows: usize) -> Self {
        debug_assert!(
            args.iter()
                .all(|v| matches!(v, Vector::Flat(_)) && v.len() == rows)
        );
        Self { args, rows }
    }
    pub fn args(&self) -> &[Vector] {
        self.args
    }
    pub fn rows(&self) -> usize {
        self.rows
    }
    pub fn len(&self) -> usize {
        self.rows
    }
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }
}

pub struct DriverContext {
    partition_index: u64,
}

impl DriverContext {
    #[doc(hidden)]
    pub fn new(partition_index: u64) -> Self {
        Self { partition_index }
    }
    pub fn partition_index(&self) -> u64 {
        self.partition_index
    }
}

pub struct EvalContext<'a> {
    cancelled: &'a dyn Fn() -> bool,
    deadline: QueryDeadline,
}

impl<'a> EvalContext<'a> {
    #[doc(hidden)]
    pub fn new(cancelled: &'a dyn Fn() -> bool, deadline: QueryDeadline) -> Self {
        Self {
            cancelled,
            deadline,
        }
    }
    pub fn is_cancelled(&self) -> bool {
        (self.cancelled)() || self.deadline.remaining_ms() == Some(0)
    }
    pub fn deadline(&self) -> QueryDeadline {
        self.deadline
    }
}

pub struct UdfArg {
    pub data_type: DataType,
    pub constant: Option<ScalarValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdfFacts {
    pub return_type: DataType,
    pub volatility: Volatility,
    pub fallibility: Fallibility,
    /// Whether the kernel may return NULL on rows it actually receives.
    pub nullable: bool,
    pub null_handling: NullHandling,
}

#[derive(Debug)]
pub enum UdfValueError {
    InvalidArgument(String),
    InvalidCast(String),
    DivisionByZero(String),
    Overflow(String),
}

#[derive(Debug)]
pub enum UdfFatalError {
    InvalidPayload(String),
    IncompatibleVersion(String),
    ContractViolation(String),
    Cancelled(String),
    ResourceExhausted(String),
}

#[derive(Debug)]
pub enum UdfError {
    Value(UdfValueError),
    Fatal(UdfFatalError),
}

impl From<UdfValueError> for UdfError {
    fn from(err: UdfValueError) -> Self {
        Self::Value(err)
    }
}

impl From<UdfFatalError> for UdfError {
    fn from(err: UdfFatalError) -> Self {
        Self::Fatal(err)
    }
}

impl From<UdfError> for FunctionError {
    fn from(err: UdfError) -> Self {
        use UdfError::{Fatal, Value};
        match err {
            Value(UdfValueError::InvalidArgument(m)) => Self::invalid_sql(m),
            Value(UdfValueError::InvalidCast(m)) => Self::type_mismatch(m),
            Value(UdfValueError::DivisionByZero(m)) => Self::new(ErrorCode::DivisionByZero, m),
            Value(UdfValueError::Overflow(m)) => Self::overflow(m),
            Fatal(UdfFatalError::InvalidPayload(m)) => Self::new(ErrorCode::DataCorruption, m),
            Fatal(UdfFatalError::IncompatibleVersion(m)) => Self::new(ErrorCode::Conflict, m),
            Fatal(UdfFatalError::ContractViolation(m)) => Self::new(ErrorCode::Internal, m),
            Fatal(UdfFatalError::Cancelled(m)) => Self::new(ErrorCode::Cancelled, m),
            Fatal(UdfFatalError::ResourceExhausted(m)) => {
                Self::new(ErrorCode::MemoryLimitExceeded, m)
            }
        }
    }
}

/// Immutable per instance. Only SQL lowering consults the binding table.
#[derive(Default)]
pub struct UdfRegistry {
    entries: BTreeMap<FunctionId, Arc<dyn ScalarUdf>>,
    bindings: BTreeMap<String, FunctionId>,
}

#[derive(Default)]
pub struct UdfRegistryBuilder(UdfRegistry);

impl UdfRegistryBuilder {
    /// Exact IDs may coexist even when their namespace and local name match.
    pub fn register_scalar(&mut self, f: Arc<dyn ScalarUdf>) -> Result<(), FunctionError> {
        let id = f.id();
        if !id.valid() || self.0.entries.contains_key(&id) {
            return Err(FunctionError::invalid_sql(format!(
                "Invalid or duplicate scalar: {id}"
            )));
        }
        if f.signatures()
            .iter()
            .any(|s| !ExternalScalarRef::valid_signature(&s.argument_types))
        {
            return Err(FunctionError::type_mismatch(format!(
                "Invalid signatures for {id}"
            )));
        }
        self.0.entries.insert(id, f);
        Ok(())
    }

    /// SQL names are case-insensitive and globally unique. Worker-only entries need no alias.
    pub fn bind_sql_name(&mut self, name: &str, id: FunctionId) -> Result<(), FunctionError> {
        let key = name.to_ascii_uppercase();
        if !FunctionId::valid_name(&key) || reserved(&key) || self.0.bindings.contains_key(&key) {
            return Err(FunctionError::invalid_sql(format!(
                "Invalid, reserved or duplicate SQL name: {name}"
            )));
        }
        if !self.0.entries.contains_key(&id) {
            return Err(FunctionError::invalid_sql(format!(
                "Unregistered scalar: {id}"
            )));
        }
        self.0.bindings.insert(key, id);
        Ok(())
    }

    pub fn build(self) -> UdfRegistry {
        self.0
    }
}

fn reserved(name: &str) -> bool {
    let reg = FuncRegistry::get();
    reg.sql_function_names()
        .any(|n| n.eq_ignore_ascii_case(name))
        || ScalarFunc::ALL.iter().any(|&f| {
            reg.scalar(f)
                .is_some_and(|e| e.sig.name.eq_ignore_ascii_case(name))
        })
        || reg.aggregates().any(|a| a.name.eq_ignore_ascii_case(name))
        || crate::registry::TABLE_FUNCTIONS
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case(name))
        || crate::registry::SYNTAX_SQL_FUNCTIONS.contains(&name)
        || crate::COMPAT_SQL_SCALARS
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case(name))
        || matches!(
            name,
            "DATE_BIN"
                | "COUNT_DISTINCT"
                | "COLUMNS"
                | "GROUPING"
                | "TRY"
                | "CASE"
                | "CAST"
                | "TRY_CAST"
                | "EXTRACT"
                | "INTERVAL"
                | "SUBSTRING"
                | "OVERLAY"
                | "TRIM"
                | "POSITION"
                | "DATE_PART"
                | "EPOCH"
                | "JSON_EXTRACT_SCALAR"
                | "JSON_EXTRACT_STRING"
                | "LIST_CONTAINS"
                | "LOG"
                | "MODE"
                | "PERCENTILE_CONT"
                | "PERCENTILE_DISC"
                | "QUANTILE_CONT"
                | "EXISTS"
                | "UNNEST"
                | "AND"
                | "OR"
                | "NOT"
                | "IN"
                | "BETWEEN"
                | "NULL"
                | "TRUE"
                | "FALSE"
        )
}

impl UdfRegistry {
    pub fn builder() -> UdfRegistryBuilder {
        UdfRegistryBuilder::default()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn sql_binding(&self, name: &str) -> Option<&FunctionId> {
        self.bindings.get(&name.to_ascii_uppercase())
    }

    pub fn require(&self, id: &FunctionId, worker: &str) -> Result<(), FunctionError> {
        if self.entries.contains_key(id) {
            return Ok(());
        }
        let available = self
            .entries
            .keys()
            .filter(|k| k.namespace == id.namespace && k.name == id.name)
            .map(|k| k.version.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let actual = if available.is_empty() {
            "missing"
        } else {
            &available
        };
        Err(FunctionError::new(
            ErrorCode::Conflict,
            format!(
                "Worker {worker}: {}.{} required version {}, available version {actual}",
                id.namespace, id.name, id.version
            ),
        ))
    }

    pub(crate) fn bind(&self, id: &FunctionId, mut args: Vec<Expr>) -> Result<Expr, FunctionError> {
        let f = self
            .entries
            .get(id)
            .ok_or_else(|| FunctionError::invalid_sql(format!("Unknown function {id}")))?;
        let types: Vec<_> = args.iter().map(Expr::get_type).collect();
        let req = ResolveRequest {
            argument_types: &types,
            args: &args,
        };
        let ResolvedSignature { argument_types } = f.resolve(&req)?;
        if !ExternalScalarRef::valid_signature(&argument_types)
            || !req.accepts(&argument_types)
            || (!f.signatures().is_empty()
                && !f
                    .signatures()
                    .iter()
                    .any(|s| s.argument_types == argument_types))
        {
            return Err(FunctionError::type_mismatch(format!(
                "Invalid implicit conversion for {id} from {types:?} to {argument_types:?}"
            )));
        }
        let inputs: Vec<_> = args
            .iter_mut()
            .zip(&argument_types)
            .map(|(e, ty)| {
                *e = crate::check::coerce_to(e.take(), ty);
                UdfArg {
                    data_type: ty.clone(),
                    constant: match e {
                        Expr::Literal(v) => Some(v.clone()),
                        _ => None,
                    },
                }
            })
            .collect();
        let payload = f.bind(&inputs)?;
        if payload.len() > ExternalScalarRef::MAX_PAYLOAD_BYTES {
            return Err(FunctionError::new(
                ErrorCode::Internal,
                format!("Oversized payload for {id}"),
            ));
        }
        let (facts, _) = f.restore(&argument_types, &payload)?;
        let udf = Box::new(ExternalScalarRef {
            id: id.clone(),
            argument_types,
            payload,
            return_type: facts.return_type,
            volatility: facts.volatility,
            fallibility: facts.fallibility,
            nullable: facts.nullable,
            null_handling: facts.null_handling,
        });
        if !udf.valid() {
            return Err(FunctionError::new(
                ErrorCode::Internal,
                format!("Invalid descriptor for {id}"),
            ));
        }
        Ok(Expr::ExternalScalar { udf, args })
    }

    pub fn restore(
        &self,
        udf: &ExternalScalarRef,
        worker: &str,
    ) -> Result<Arc<dyn BoundUdf>, FunctionError> {
        if !udf.valid() {
            return Err(FunctionError::new(
                ErrorCode::DataCorruption,
                "Invalid external scalar descriptor",
            ));
        }
        self.require(&udf.id, worker)?;
        let f = &self.entries[&udf.id];
        let mismatch = || {
            FunctionError::new(
                ErrorCode::Conflict,
                format!(
                    "Worker {worker}: incompatible signature or facts for {}",
                    udf.id
                ),
            )
        };
        if !f.signatures().is_empty()
            && !f
                .signatures()
                .iter()
                .any(|s| s.argument_types == udf.argument_types)
        {
            return Err(mismatch());
        }
        let (facts, bound) =
            f.restore(&udf.argument_types, &udf.payload)
                .map_err(|err| match err {
                    UdfError::Value(_) => FunctionError::new(
                        ErrorCode::DataCorruption,
                        format!("Invalid descriptor for {}: {err:?}", udf.id),
                    ),
                    UdfError::Fatal(_) => FunctionError::from(err),
                })?;
        if facts
            != (UdfFacts {
                return_type: udf.return_type.clone(),
                volatility: udf.volatility,
                fallibility: udf.fallibility,
                nullable: udf.nullable,
                null_handling: udf.null_handling,
            })
        {
            return Err(mismatch());
        }
        Ok(bound)
    }
}
