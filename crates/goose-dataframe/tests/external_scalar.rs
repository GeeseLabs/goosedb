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

use goose_dataframe::{DataFrameError, Database, DatabaseOptions};
use goose_exec::udf::*;
use goose_ir::{DataType, ErrorCode, Fallibility, ScalarValue, Volatility};
use goose_vector::Vector;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

struct TestFn(&'static str, Vec<ResolvedSignature>, Arc<AtomicUsize>);

impl ScalarUdf for TestFn {
    fn id(&self) -> FunctionId {
        FunctionId::new("test", self.0, 1)
    }
    fn signatures(&self) -> &[ResolvedSignature] {
        &self.1
    }
    fn bind(&self, _: &[UdfArg]) -> Result<Vec<u8>, UdfError> {
        Ok(vec![])
    }
    fn restore(&self, _: &[DataType], _: &[u8]) -> Result<(UdfFacts, Arc<dyn BoundUdf>), UdfError> {
        Ok((
            UdfFacts {
                return_type: DataType::Int64,
                nullable: false,
                null_handling: if matches!(self.0, "TEST_SENTINEL" | "TEST_BAD_CALLED") {
                    NullHandling::CalledOnNullInput
                } else {
                    NullHandling::default()
                },
                volatility: if self.0 == "TEST_COUNTER" {
                    Volatility::Volatile
                } else {
                    Volatility::Immutable
                },
                fallibility: Fallibility::Fallible,
            },
            Arc::new(Bound(self.0, self.2.clone())),
        ))
    }
}
struct Bound(&'static str, Arc<AtomicUsize>);
impl BoundUdf for Bound {
    fn create_state(&self, ctx: &DriverContext) -> Result<Box<dyn UdfState>, UdfError> {
        assert_eq!(ctx.partition_index(), 0);
        self.1.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(State(self.0, 0)))
    }
}
struct State(&'static str, i64);
impl UdfState for State {
    fn invoke(
        &mut self,
        batch: &ScalarBatch<'_>,
        _ctx: &EvalContext<'_>,
    ) -> Result<Vector, UdfError> {
        let rows = batch.rows();
        let args = batch.args();
        assert!(rows > 0);
        assert!(!_ctx.is_cancelled());
        assert_eq!(batch.len(), rows);
        if !matches!(self.0, "TEST_SENTINEL" | "TEST_BAD_CALLED") {
            assert!(args.iter().all(|a| (0..rows).all(|r| !a.is_null(r))));
        }
        assert!(
            args.iter()
                .all(|a| matches!(a, Vector::Flat(_)) && a.len() == rows)
        );
        let mut out = Vec::new();
        for i in 0..rows {
            out.push(match self.0 {
                "TEST_COUNTER" => {
                    self.1 += 1;
                    ScalarValue::Int64(self.1)
                }
                "TEST_BAD_NULL" | "TEST_BAD_CALLED" => ScalarValue::Null(DataType::Int64),
                "TEST_SENTINEL" if args[0].is_null(i) => ScalarValue::Int64(-99),
                "TEST_BAD_LEN" => break,
                "TEST_BAD_TYPE" => ScalarValue::Boolean(false),
                "TEST_CONFLICT" => {
                    return Err(UdfError::Fatal(UdfFatalError::IncompatibleVersion(
                        "test".into(),
                    )));
                }
                _ => match args[0].get_scalar(i) {
                    ScalarValue::Int64(x) if self.0 == "TEST_FAIL_NEG" && x < 0 => {
                        return Err(UdfError::Value(UdfValueError::Overflow("negative".into())));
                    }
                    ScalarValue::Int64(x) => ScalarValue::Int64(x * 2),
                    x => x,
                },
            });
        }
        let ty = if self.0 == "TEST_BAD_TYPE" {
            DataType::Boolean
        } else {
            DataType::Int64
        };
        Vector::from_scalars(&ty, &out)
            .map_err(|e| UdfError::Fatal(UdfFatalError::ContractViolation(e.to_string())))
    }
}
fn database() -> (Arc<Database>, Arc<AtomicUsize>) {
    let instances = Arc::new(AtomicUsize::new(0));
    let functions: Vec<_> = [
        "TEST_COUNTER",
        "TEST_DOUBLE",
        "TEST_FAIL_NEG",
        "TEST_SENTINEL",
        "TEST_BAD_NULL",
        "TEST_BAD_CALLED",
        "TEST_PAIR",
        "TEST_BAD_LEN",
        "TEST_BAD_TYPE",
        "TEST_CONFLICT",
    ]
    .into_iter()
    .map(|name| {
        let mut signatures = vec![ResolvedSignature {
            argument_types: vec![DataType::Int64; if name == "TEST_PAIR" { 2 } else { 1 }],
        }];
        if name == "TEST_COUNTER" {
            signatures.push(ResolvedSignature {
                argument_types: vec![],
            });
        }
        Arc::new(TestFn(name, signatures, instances.clone())) as Arc<dyn ScalarUdf>
    })
    .collect();
    let mut builder = UdfRegistry::builder();
    for f in functions
        .into_iter()
        .chain([Arc::new(DecDouble) as Arc<dyn ScalarUdf>])
    {
        let id = f.id();
        builder.register_scalar(f).unwrap();
        builder.bind_sql_name(&id.name, id.clone()).unwrap();
    }
    let opts = DatabaseOptions::default()
        .with_num_threads(1)
        .with_udf_registry(Arc::new(builder.build()));
    (Database::open(":memory:", opts).unwrap(), instances)
}
fn query(db: &Arc<Database>, sql: &str) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let batches = db.query(sql, &[])?.collect_with_profile()?.0;
    Ok(batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
        .collect())
}

#[test]
fn counter_slots_are_independent_and_reset_across_attempts() {
    let (db, instances) = database();
    assert!(
        query(
            &db,
            "SELECT test_counter() FROM generate_series(1,2) t(x) WHERE x>9"
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(instances.load(Ordering::Relaxed), 0);
    for run in 1..=2 {
        let rows = query(
            &db,
            "SELECT test_counter(), test_counter() FROM generate_series(1,9000) t(x) WHERE x % 2 = 0",
        ).unwrap();
        assert_eq!(rows.len(), 4500);
        assert_eq!(instances.load(Ordering::Relaxed), run * 2);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row, &vec![ScalarValue::Int64(i as i64 + 1); 2]);
        }
    }
    assert_eq!(
        query(&db, "SELECT max(test_counter()) FROM generate_series(1,15)").unwrap(),
        vec![vec![ScalarValue::Int64(15)]]
    );
}

#[test]
fn active_lanes_filter_and_aggregate() {
    let (db, _) = database();
    let null = ScalarValue::Null(DataType::Int64);
    let rows = query(
        &db,
        "SELECT CASE WHEN x > 0 THEN test_fail_neg(x) END FROM generate_series(-1,2) t(x)",
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![null.clone()],
            vec![null.clone()],
            vec![ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(4)]
        ]
    );
    let rows = query(
        &db,
        "SELECT TRY(test_fail_neg(x)) FROM generate_series(-1,1) t(x)",
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![null],
            vec![ScalarValue::Int64(0)],
            vec![ScalarValue::Int64(2)]
        ]
    );
    assert_eq!(
        query(
            &db,
            "SELECT max(test_double(x)) FROM generate_series(1,15) t(x) WHERE test_double(x) < 10"
        )
        .unwrap(),
        vec![vec![ScalarValue::Int64(8)]]
    );
    assert_eq!(
        query(&db, "SELECT test_double(test_double(3))").unwrap(),
        vec![vec![ScalarValue::Int64(12)]]
    );
    assert_eq!(
        query(&db, "SELECT test_double(NULL)").unwrap(),
        vec![vec![ScalarValue::Null(DataType::Int64)]]
    );
    for sql in [
        "SELECT x<0 OR test_fail_neg(x)>=0 FROM generate_series(-1,1) t(x)",
        "SELECT x>=0 AND test_fail_neg(x)>=0 FROM generate_series(-1,1) t(x)",
        "SELECT COALESCE(CASE WHEN x<0 THEN 0 END,test_fail_neg(x)) FROM generate_series(-1,1) t(x)",
    ] {
        assert_eq!(query(&db, sql).unwrap().len(), 3);
    }
    let bare = Database::open(":memory:", Default::default()).unwrap();
    assert!(query(&bare, "SELECT test_double(1)").is_err());
}

#[test]
fn errors_survive_try_and_forbidden_placements_fail_at_bind() {
    let (db, _) = database();
    for expr in [
        "CASE WHEN true THEN test_counter() END",
        "COALESCE(test_counter(),0)",
        "true AND test_counter()>0",
        "false OR test_counter()>0",
        "TRY(test_counter())",
        "TRY(test_double(1) + random())",
    ] {
        let sql = format!("SELECT {expr}");
        assert_eq!(
            db.query(&sql, &[]).err().unwrap().code,
            ErrorCode::NotSupported,
            "{sql}"
        );
    }
    for (name, code) in [
        ("test_bad_len", ErrorCode::Internal),
        ("test_bad_type", ErrorCode::Internal),
        ("test_conflict", ErrorCode::Conflict),
    ] {
        let sql = format!("SELECT TRY({name}(1))");
        assert_eq!(query(&db, &sql).unwrap_err().code, code, "{sql}");
    }
}

#[test]
fn filtered_aggregate_arguments_observe_only_selected_rows() {
    let (db, _) = database();
    for (select, expected) in [
        (
            "MAX(test_fail_neg(x)) FILTER (WHERE x >= 0)",
            vec![ScalarValue::Int64(2)],
        ),
        (
            "MAX(test_fail_neg(x)) FILTER (WHERE x >= 0), COUNT(*)",
            vec![ScalarValue::Int64(2), ScalarValue::Int64(3)],
        ),
        (
            "MAX(test_fail_neg(x)) FILTER (WHERE x > 100)",
            vec![ScalarValue::Null(DataType::Int64)],
        ),
        (
            "MAX(test_fail_neg(x)) FILTER (WHERE x >= 0 AND random() >= 0)",
            vec![ScalarValue::Int64(2)],
        ),
    ] {
        let sql = format!("SELECT {select} FROM generate_series(-1, 1) t(x)");
        assert_eq!(query(&db, &sql).unwrap(), vec![expected], "{sql}");
    }
    let sql = "SELECT MAX(test_counter(x)) FILTER (WHERE x >= 0) FROM generate_series(-1, 1) t(x)";
    assert_eq!(query(&db, sql).unwrap_err().code, ErrorCode::NotSupported);
}

#[test]
fn strict_nulls_are_skipped_and_called_on_null_can_observe_them() {
    let (db, _) = database();
    let null = ScalarValue::Null(DataType::Int64);
    let sql = "SELECT test_pair(CASE WHEN x>=0 THEN x END, CASE WHEN x<>0 THEN x END),
        test_sentinel(CASE WHEN x>=0 THEN x END), test_double(NULL)
        FROM generate_series(-1,1) t(x)";
    assert_eq!(
        query(&db, sql).unwrap(),
        vec![
            vec![null.clone(), ScalarValue::Int64(-99), null.clone()],
            vec![null.clone(), ScalarValue::Int64(0), null.clone()],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(2), null],
        ]
    );
    for expr in ["test_bad_null(1)", "test_bad_called(NULL)"] {
        let error = query(&db, &format!("SELECT TRY({expr})")).unwrap_err();
        assert_eq!(error.code, ErrorCode::Internal);
        assert!(error.to_string().contains("nullable=false"), "{error}");
    }
}

struct DecDouble;
impl ScalarUdf for DecDouble {
    fn id(&self) -> FunctionId {
        FunctionId::new("test", "dec_double", 1)
    }
    fn resolve(&self, req: &ResolveRequest<'_>) -> Result<ResolvedSignature, UdfError> {
        // Propose an implicit cast for other inputs. The engine must reject illegal casts.
        let argument_types = match req.argument_types {
            [DataType::Decimal(..)] => req.argument_types.to_vec(),
            _ => vec![DataType::Decimal(20, 0)],
        };
        Ok(ResolvedSignature { argument_types })
    }
    fn bind(&self, _: &[UdfArg]) -> Result<Vec<u8>, UdfError> {
        Ok(vec![])
    }
    fn restore(
        &self,
        types: &[DataType],
        payload: &[u8],
    ) -> Result<(UdfFacts, Arc<dyn BoundUdf>), UdfError> {
        let [ty @ DataType::Decimal(..)] = types else {
            return Err(UdfFatalError::InvalidPayload("expected decimal".into()).into());
        };
        assert!(payload.is_empty());
        Ok((
            UdfFacts {
                return_type: ty.clone(),
                nullable: false,
                null_handling: NullHandling::Strict,
                volatility: Volatility::Immutable,
                fallibility: Fallibility::Fallible,
            },
            Arc::new(Self),
        ))
    }
}
impl BoundUdf for DecDouble {
    fn create_state(&self, _: &DriverContext) -> Result<Box<dyn UdfState>, UdfError> {
        Ok(Box::new(Self))
    }
}
impl UdfState for DecDouble {
    fn invoke(&mut self, batch: &ScalarBatch<'_>, _: &EvalContext<'_>) -> Result<Vector, UdfError> {
        let input = &batch.args()[0];
        let mut out = Vec::new();
        for i in 0..batch.len() {
            let ScalarValue::Decimal128(n, p, s) = input.get_scalar(i) else {
                panic!("expected decimal")
            };
            let doubled = n
                .checked_mul(2)
                .filter(|v| v.unsigned_abs() < 10u128.pow(p.into()))
                .ok_or_else(|| UdfValueError::Overflow("decimal overflow".into()))?;
            out.push(ScalarValue::Decimal128(doubled, p, s));
        }
        Vector::from_scalars(&input.data_type(), &out)
            .map_err(|e| UdfFatalError::ContractViolation(e.to_string()).into())
    }
}

#[test]
fn decimal_resolution_preserves_precision_and_scale() {
    let (db, _) = database();
    let sql = "SELECT dec_double(CAST(1.25 AS DECIMAL(5,2))), dec_double(CAST(-2.003 AS DECIMAL(28,3))), dec_double(x) FROM generate_series(1,1) t(x)";
    assert_eq!(
        query(&db, sql).unwrap(),
        vec![vec![
            ScalarValue::Decimal128(250, 5, 2),
            ScalarValue::Decimal128(-4006, 28, 3),
            ScalarValue::Decimal128(2, 20, 0)
        ]]
    );
    for sql in ["SELECT dec_double(true)", "SELECT dec_double(1,2)"] {
        assert_eq!(query(&db, sql).unwrap_err().code, ErrorCode::TypeMismatch);
    }
}

struct BadDec([ResolvedSignature; 1]);
impl ScalarUdf for BadDec {
    fn id(&self) -> FunctionId {
        FunctionId::new("test", "bad_dec", 1)
    }
    fn signatures(&self) -> &[ResolvedSignature] {
        &self.0
    }
    fn bind(&self, _: &[UdfArg]) -> Result<Vec<u8>, UdfError> {
        Ok(vec![])
    }
    fn restore(&self, _: &[DataType], _: &[u8]) -> Result<(UdfFacts, Arc<dyn BoundUdf>), UdfError> {
        Ok((
            UdfFacts {
                return_type: DataType::Decimal(3, 0),
                nullable: false,
                null_handling: NullHandling::Strict,
                volatility: Volatility::Immutable,
                fallibility: Fallibility::Infallible,
            },
            Arc::new(BadDecState),
        ))
    }
}
struct BadDecState;
impl BoundUdf for BadDecState {
    fn create_state(&self, _: &DriverContext) -> Result<Box<dyn UdfState>, UdfError> {
        Ok(Box::new(Self))
    }
}
impl UdfState for BadDecState {
    fn invoke(&mut self, batch: &ScalarBatch<'_>, _: &EvalContext<'_>) -> Result<Vector, UdfError> {
        Ok(Vector::new_constant(
            ScalarValue::Decimal128(1000, 3, 0),
            batch.len(),
        ))
    }
}

#[test]
fn out_of_precision_decimal_output_is_uncatchable_contract_violation() {
    let mut reg = UdfRegistryBuilder::default();
    let bad = Arc::new(BadDec([ResolvedSignature {
        argument_types: vec![],
    }]));
    reg.register_scalar(bad.clone()).unwrap();
    reg.bind_sql_name("bad_dec", bad.id()).unwrap();
    let db = Database::open(
        ":memory:",
        DatabaseOptions::new().with_udf_registry(Arc::new(reg.build())),
    )
    .unwrap();
    for sql in ["SELECT bad_dec()", "SELECT TRY(bad_dec())"] {
        assert_eq!(query(&db, sql).unwrap_err().code, ErrorCode::Internal, "{sql}");
    }
}
