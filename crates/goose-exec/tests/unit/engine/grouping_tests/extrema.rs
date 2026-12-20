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

//! Ungrouped MIN/MAX answered from endpoints that the scanned table proves.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_exec::config::ExecutionConfig;
use goose_exec::error::ExecError;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::metrics::ExecutionProfile;
use goose_exec::metrics::ExecutionProfileNode;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_vector::ColumnEndpoints;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::ScanByteBudget;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::engine::ExecutionContext;
use crate::engine::grouping::GroupingRequest;
use crate::engine::grouping::extrema::witness_source;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

type Proofs = HashMap<String, Option<ColumnEndpoints>>;

/// Memory rows with endpoints that a caller declares proven, counting every scan and
/// every endpoint request. A missing or `None` entry leaves the column unproven.
struct ProvenSource {
    inner: MemoryTableSource,
    endpoints: Proofs,
    /// Columns addressable by a projection, when they differ from `schema()`.
    scan_schema: Option<Schema>,
    /// A column whose scan reports corrupt data, as an unsupported Parquet type does.
    corrupt: Option<usize>,
    plans: AtomicUsize,
    reads: AtomicUsize,
    requests: AtomicUsize,
}

impl TableSource for ProvenSource {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn schema(&self) -> &Schema {
        self.inner.schema()
    }
    fn scan_schema(&self) -> &Schema {
        self.scan_schema.as_ref().unwrap_or(self.inner.schema())
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }
    fn exact_column_endpoints(
        &self,
        column: &str,
        interrupt: &(dyn Fn() -> exn::Result<(), IoError> + Sync),
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> exn::Result<Option<ColumnEndpoints>, IoError> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        interrupt()?;
        let Some(Some(endpoints)) = self.endpoints.get(column) else {
            return Ok(None);
        };
        let payload = |value: &ScalarValue| match value {
            ScalarValue::Utf8(s) => s.len(),
            ScalarValue::Binary(b) => b.len(),
            _ => 0,
        };
        let bytes = match endpoints {
            ColumnEndpoints::Range { min, max } => payload(min) + payload(max),
            ColumnEndpoints::NoValue => 0,
        };
        // Like a real source, admit the values before copying them.
        Ok(reserve(bytes).then(|| endpoints.clone()))
    }
    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plans.fetch_add(1, Ordering::Relaxed);
        if let Some(corrupt) = self.corrupt
            && projection.is_none_or(|columns| columns.contains(&corrupt))
        {
            exn::bail!(IoError::data_corruption("Unsupported column type"));
        }
        self.inner.plan_morsels(projection, filters, morsel_size)
    }
    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.read_morsel(morsel, batch_size)
    }
}

impl ProvenSource {
    fn new(schema: Schema, batches: Vec<RowVector>, endpoints: Proofs) -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryTableSource::new("t", schema, batches),
            endpoints,
            scan_schema: None,
            corrupt: None,
            plans: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
        })
    }

    fn scans(&self) -> usize {
        self.plans.load(Ordering::Relaxed) + self.reads.load(Ordering::Relaxed)
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }
}

fn range(min: ScalarValue, max: ScalarValue) -> Option<ColumnEndpoints> {
    Some(ColumnEndpoints::Range { min, max })
}

struct Table {
    schema: Schema,
    a: Field,
    b: Field,
    c: Field,
}

impl Table {
    fn new() -> Self {
        let field = |name: &str, dt| Field::new(name, dt, true).with_id(next_column_id());
        let (a, b, c) = (
            field("a", DataType::Int64),
            field("b", DataType::Date32),
            field("c", DataType::Int64),
        );
        Self {
            schema: Schema::new(vec![a.clone(), b.clone(), c.clone()]),
            a,
            b,
            c,
        }
    }

    /// `a` holds both signed extremes, `b` dates and `c` only NULL.
    fn rows(&self) -> RowVector {
        let column =
            |dt: &DataType, values: Vec<ScalarValue>| Vector::from_scalars(dt, &values).unwrap();
        let null = |dt: &DataType| ScalarValue::Null(dt.clone());
        RowVector::new_with_rows(
            Arc::new(self.schema.clone()),
            vec![
                column(
                    &DataType::Int64,
                    vec![
                        ScalarValue::Int64(3),
                        ScalarValue::Int64(i64::MIN),
                        null(&DataType::Int64),
                        ScalarValue::Int64(i64::MAX),
                    ],
                ),
                column(
                    &DataType::Date32,
                    vec![
                        ScalarValue::Date32(10),
                        ScalarValue::Date32(-5),
                        ScalarValue::Date32(7),
                        null(&DataType::Date32),
                    ],
                ),
                column(&DataType::Int64, vec![null(&DataType::Int64); 4]),
            ],
            4,
        )
        .unwrap()
    }

    fn proven(&self) -> Proofs {
        HashMap::from([
            (
                "a".to_string(),
                range(ScalarValue::Int64(i64::MIN), ScalarValue::Int64(i64::MAX)),
            ),
            (
                "b".to_string(),
                range(ScalarValue::Date32(-5), ScalarValue::Date32(10)),
            ),
            ("c".to_string(), Some(ColumnEndpoints::NoValue)),
        ])
    }

    fn source(&self, batches: Vec<RowVector>, endpoints: Proofs) -> Arc<ProvenSource> {
        ProvenSource::new(self.schema.clone(), batches, endpoints)
    }

    fn scan(&self) -> TableScanSpec {
        TableScanSpec::new("t", self.schema.clone())
    }

    /// A scan that reads only `fields`.
    fn scan_of(&self, fields: &[&Field]) -> TableScanSpec {
        let projection = fields
            .iter()
            .map(|field| self.schema.fields.iter().position(|f| f == *field).unwrap())
            .collect();
        TableScanSpec {
            projection: Some(projection),
            ..self.scan()
        }
    }
}

fn aggregate(func: AggFunc, field: &Field, distinct: bool, filter: Option<Expr>) -> Expr {
    Expr::Aggregate {
        func,
        args: vec![col_ref(field)],
        distinct,
        filter: filter.map(Box::new),
        order_by: vec![],
        data_type: field.data_type.clone(),
        ignore_nulls: false,
        limit: None,
    }
}

fn min(field: &Field) -> Expr {
    aggregate(AggFunc::Min, field, false, None)
}

fn max(field: &Field) -> Expr {
    aggregate(AggFunc::Max, field, false, None)
}

fn plan(spec: TableScanSpec, aggr_exprs: Vec<Expr>, mode: HashAggMode) -> PhysicalPlan {
    let input = PhysicalPlan::Scan { spec };
    let input_schema = input.schema();
    let fields = aggr_exprs
        .iter()
        .enumerate()
        .flat_map(|(i, e)| {
            let spec = AggSpec::from_expr(e, &input_schema).unwrap();
            match mode {
                HashAggMode::Partial => spec.partial_fields(i),
                _ => vec![Field::new(format!("agg{i}"), spec.output_type, true)],
            }
        })
        .collect();
    PhysicalPlan::HashAgg {
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(input),
        group_exprs: vec![],
        aggr_exprs,
        mode,
        schema: Schema::new(fields),
    }
}

/// A final aggregate over the partial aggregate of a scan.
fn two_phase(spec: TableScanSpec, aggr_exprs: Vec<Expr>) -> PhysicalPlan {
    let PhysicalPlan::HashAgg { schema, .. } =
        plan(spec.clone(), aggr_exprs.clone(), HashAggMode::Single)
    else {
        unreachable!()
    };
    PhysicalPlan::HashAgg {
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(plan(spec, aggr_exprs.clone(), HashAggMode::Partial)),
        group_exprs: vec![],
        aggr_exprs,
        mode: HashAggMode::Final,
        schema,
    }
}

fn execute_with(
    source: Arc<dyn TableSource>,
    plan: &PhysicalPlan,
    config: &ExecutionConfig,
) -> (Vec<Vec<ScalarValue>>, ExecutionProfile) {
    let catalog = HashMap::from([("t".to_string(), source)]);
    let ctx = ExecutionContext::local(config, &catalog);
    let (batches, profile) = crate::engine::execute_physical_plan(plan, &ctx).unwrap();
    let rows = batches
        .iter()
        .map(RowVector::compact)
        .flat_map(|b| (0..b.num_rows).map(move |r| b.get_row(r)))
        .collect();
    (rows, profile)
}

fn execute(
    source: &Arc<ProvenSource>,
    plan: &PhysicalPlan,
    drivers: usize,
) -> (Vec<Vec<ScalarValue>>, ExecutionProfile) {
    let config = ExecutionConfig::default().with_num_drivers(drivers);
    execute_with(Arc::clone(source) as Arc<dyn TableSource>, plan, &config)
}

/// Runs a global aggregate on two drivers and returns its single row.
fn run(source: &Arc<ProvenSource>, plan: &PhysicalPlan) -> (Vec<ScalarValue>, ExecutionProfile) {
    let (mut rows, profile) = execute(source, plan, 2);
    assert_eq!(rows.len(), 1);
    (rows.remove(0), profile)
}

fn witness_node(profile: &ExecutionProfile) -> Option<&ExecutionProfileNode> {
    fn find(node: &ExecutionProfileNode) -> Option<&ExecutionProfileNode> {
        if node.operator.contains("[extrema from metadata]") {
            return Some(node);
        }
        node.children.iter().find_map(find)
    }
    find(profile.root.as_ref()?)
}

fn bytes_scanned(profile: &ExecutionProfile) -> u64 {
    let root = profile.root.as_ref().unwrap();
    root.sum_metric(|n| n.metrics.bytes_scanned)
}

fn assert_metadata_only(source: &ProvenSource, profile: &ExecutionProfile) {
    assert_eq!(source.scans(), 0, "no morsel may be planned or read");
    assert!(witness_node(profile).is_some());
    assert_eq!(bytes_scanned(profile), 0);
}

/// Whether the witness replaces the scan under an ungrouped aggregate plan.
fn witnessed(
    plan: &PhysicalPlan,
    filters: &[RuntimeFilter],
    ctx: &ExecutionContext<'_>,
) -> exn::Result<bool, ExecError> {
    let PhysicalPlan::HashAgg {
        input,
        aggr_exprs,
        schema,
        mode,
        ..
    } = plan
    else {
        unreachable!()
    };
    let request = GroupingRequest {
        plan: None,
        input,
        group_exprs: vec![],
        aggr_exprs,
        mode: mode.clone(),
        schema,
        default_groups: &[],
        default_key_positions: &[],
        operator: String::new(),
        needed_output_cols: None,
        positional_input: None,
    };
    Ok(witness_source(&request, filters, ctx)?.is_some())
}

#[test]
fn grouping_extrema_answer_from_proven_endpoints_without_scanning() {
    let t = Table::new();
    let source = t.source(vec![t.rows()], t.proven());
    // Several aggregates over the same and different columns, including duplicates.
    let aggs = vec![
        min(&t.a),
        max(&t.a),
        max(&t.b),
        min(&t.b),
        min(&t.a),
        max(&t.c),
    ];
    let (row, profile) = run(&source, &plan(t.scan(), aggs, HashAggMode::Single));
    assert_metadata_only(&source, &profile);
    // Each distinct column is proven once.
    assert_eq!(source.requests(), 3);
    assert_eq!(
        row,
        [
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Date32(10),
            ScalarValue::Date32(-5),
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Null(DataType::Int64),
        ]
    );
}

#[test]
fn grouping_extrema_partial_and_final_phases_match_the_scan() {
    let t = Table::new();
    let aggs = || vec![min(&t.a), max(&t.b), max(&t.c)];
    let proven = t.source(vec![t.rows()], t.proven());
    let (witnessed, profile) = execute(&proven, &plan(t.scan(), aggs(), HashAggMode::Partial), 1);
    assert_metadata_only(&proven, &profile);
    let scanned = t.source(vec![t.rows()], HashMap::new());
    let (expected, profile) = execute(&scanned, &plan(t.scan(), aggs(), HashAggMode::Partial), 1);
    assert!(scanned.scans() > 0 && witness_node(&profile).is_none());
    assert_eq!(witnessed, expected);

    let proven = t.source(vec![t.rows()], t.proven());
    let (row, profile) = run(&proven, &two_phase(t.scan(), aggs()));
    assert_metadata_only(&proven, &profile);
    assert_eq!(
        row,
        [
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Date32(10),
            ScalarValue::Null(DataType::Int64),
        ]
    );
}

#[test]
fn grouping_extrema_of_empty_and_all_null_tables_are_null() {
    let t = Table::new();
    let nothing = HashMap::from([
        ("a".to_string(), Some(ColumnEndpoints::NoValue)),
        ("c".to_string(), Some(ColumnEndpoints::NoValue)),
    ]);
    for batches in [vec![], vec![t.rows()]] {
        let source = t.source(batches, nothing.clone());
        let aggs = vec![min(&t.c), max(&t.c)];
        let (row, profile) = run(
            &source,
            &plan(t.scan_of(&[&t.c]), aggs, HashAggMode::Single),
        );
        assert_metadata_only(&source, &profile);
        assert_eq!(row, vec![ScalarValue::Null(DataType::Int64); 2]);
    }
}

#[test]
fn grouping_extrema_fall_back_to_the_scan_without_a_complete_proof() {
    let t = Table::new();
    let positive = col_ref(&t.a).gt(lit(0i64));
    let unproven_b: Proofs = t.proven().into_iter().filter(|(k, _)| k != "b").collect();
    let a_and_b = || t.scan_of(&[&t.a, &t.b]);
    // (endpoints, scan, aggregates, whether the table may be asked for a proof)
    let cases = [
        // The table cannot prove one column, as with deletes or missing statistics.
        (unproven_b, a_and_b(), vec![min(&t.a), max(&t.b)], true),
        // The scan reads columns that no aggregate reads.
        (t.proven(), t.scan(), vec![min(&t.a), max(&t.b)], false),
        // A scan predicate removes rows that the endpoints still describe.
        (
            t.proven(),
            TableScanSpec {
                filters: vec![positive.clone()],
                ..t.scan_of(&[&t.a])
            },
            vec![min(&t.a)],
            false,
        ),
        (
            t.proven(),
            TableScanSpec {
                limit: Some(1),
                ..t.scan_of(&[&t.b])
            },
            vec![min(&t.b)],
            false,
        ),
        // FILTER removes rows for one aggregate; it is checked before any proof.
        (
            t.proven(),
            a_and_b(),
            vec![
                min(&t.b),
                aggregate(AggFunc::Min, &t.a, false, Some(positive)),
            ],
            false,
        ),
        (
            t.proven(),
            a_and_b(),
            vec![min(&t.a), aggregate(AggFunc::Max, &t.b, true, None)],
            false,
        ),
        // Other aggregates need the rows themselves.
        (
            t.proven(),
            t.scan_of(&[&t.a]),
            vec![min(&t.a), goose_ir::count(col_ref(&t.a))],
            false,
        ),
    ];
    for (endpoints, spec, aggs, asked) in cases {
        let plan = plan(spec, aggs, HashAggMode::Single);
        let source = t.source(vec![t.rows()], endpoints);
        let (row, profile) = run(&source, &plan);
        assert!(source.scans() > 0);
        assert!(witness_node(&profile).is_none());
        assert_eq!(source.requests() > 0, asked, "{plan:?}");
        // The same scan over a source that proves nothing is the reference.
        let (expected, _) = run(&t.source(vec![t.rows()], HashMap::new()), &plan);
        assert_eq!(row, expected);
    }
    // The FILTER clause keeps only positive values.
    let positive = col_ref(&t.a).gt(lit(0i64));
    let aggs = vec![aggregate(AggFunc::Min, &t.a, false, Some(positive))];
    let plan = plan(t.scan_of(&[&t.a]), aggs, HashAggMode::Single);
    let (row, _) = run(&t.source(vec![t.rows()], t.proven()), &plan);
    assert_eq!(row, [ScalarValue::Int64(3)]);
}

#[test]
fn grouping_extrema_leave_unaggregated_columns_to_the_scan_checks() {
    let t = Table::new();
    let source = Arc::new(ProvenSource {
        corrupt: Some(1),
        ..Arc::into_inner(t.source(vec![t.rows()], t.proven())).unwrap()
    });
    let catalog = HashMap::from([("t".to_string(), source.clone() as Arc<dyn TableSource>)]);
    let config = ExecutionConfig::default();
    let ctx = ExecutionContext::local(&config, &catalog);
    // `b` is projected but not aggregated; its scan reports the corruption.
    for spec in [t.scan_of(&[&t.a, &t.b]), t.scan()] {
        let extrema = plan(spec, vec![min(&t.a)], HashAggMode::Single);
        let Err(error) = crate::engine::execute_physical_plan(&extrema, &ctx) else {
            panic!("the scan reads the corrupt column");
        };
        assert_eq!(error.code, ErrorCode::DataCorruption);
    }
    assert_eq!(source.requests(), 0);
    // Without `b`, the proven endpoints answer.
    let extrema = plan(t.scan_of(&[&t.a]), vec![min(&t.a)], HashAggMode::Single);
    assert!(witnessed(&extrema, &[], &ctx).unwrap());
}

#[test]
fn grouping_extrema_ignore_runtime_filters_worker_shards_and_foreign_columns() {
    let t = Table::new();
    let source = t.source(vec![t.rows()], t.proven());
    let catalog = HashMap::from([("t".to_string(), source.clone() as Arc<dyn TableSource>)]);
    let config = ExecutionConfig::default();
    let ctx = ExecutionContext::local(&config, &catalog);
    let max_a = plan(t.scan_of(&[&t.a]), vec![max(&t.a)], HashAggMode::Single);
    assert!(witnessed(&max_a, &[], &ctx).unwrap());
    assert!(!witnessed(&max_a, &[RuntimeFilter::empty("a")], &ctx).unwrap());
    // A distributed worker plans only its own files.
    let mut worker = ctx.clone();
    worker.worker_shard = Some((0, 2));
    assert!(!witnessed(&max_a, &[], &worker).unwrap());
    assert_eq!(source.requests(), 1);

    // The table's column of that name has another type than the scan expects.
    let narrow = Field::new("a", DataType::Int32, true);
    let foreign = ProvenSource::new(
        Schema::new(vec![narrow, t.b.clone(), t.c.clone()]),
        vec![],
        t.proven(),
    );
    let catalog = HashMap::from([("t".to_string(), foreign.clone() as Arc<dyn TableSource>)]);
    let ctx = ExecutionContext::local(&config, &catalog);
    assert!(!witnessed(&max_a, &[], &ctx).unwrap());
    assert_eq!(foreign.requests(), 0);
    // A projection maps the scan's slots to the table's own columns.
    let max_b = plan(t.scan_of(&[&t.b]), vec![max(&t.b)], HashAggMode::Single);
    assert!(witnessed(&max_b, &[], &ctx).unwrap());
    assert_eq!(foreign.requests(), 1);
}

#[test]
fn grouping_extrema_resolve_projections_against_the_scan_schema() {
    let t = Table::new();
    // A virtual column that projections address beyond the table's own schema.
    let tag = Field::new("tag", DataType::Utf8, true).with_id(next_column_id());
    let mut fields = t.schema.fields.clone();
    fields.push(tag.clone());
    let proofs = HashMap::from([(
        "tag".to_string(),
        range(ScalarValue::Utf8("x".into()), ScalarValue::Utf8("y".into())),
    )]);
    let source = Arc::new(ProvenSource {
        scan_schema: Some(Schema::new(fields.clone())),
        ..Arc::into_inner(t.source(vec![], proofs)).unwrap()
    });
    let catalog = HashMap::from([("t".to_string(), source.clone() as Arc<dyn TableSource>)]);
    let config = ExecutionConfig::default();
    let ctx = ExecutionContext::local(&config, &catalog);
    let spec = TableScanSpec {
        projection: Some(vec![3]),
        ..TableScanSpec::new("t", Schema::new(fields))
    };
    let extrema = plan(spec, vec![max(&tag)], HashAggMode::Single);
    assert!(witnessed(&extrema, &[], &ctx).unwrap());
    assert_eq!(source.requests(), 1);
}

#[test]
fn grouping_extrema_report_an_expired_deadline() {
    let t = Table::new();
    let source = t.source(vec![t.rows()], t.proven());
    let catalog = HashMap::from([("t".to_string(), source.clone() as Arc<dyn TableSource>)]);
    let config = ExecutionConfig {
        query_deadline: QueryDeadline::after_ms(Some(0)),
        ..ExecutionConfig::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);
    let max_a = plan(t.scan_of(&[&t.a]), vec![max(&t.a)], HashAggMode::Single);
    let error = witnessed(&max_a, &[], &ctx).unwrap_err();
    assert_eq!(error.code, ErrorCode::Cancelled);
    assert_eq!(source.requests(), 1);
}

#[test]
fn grouping_extrema_admit_the_witness_once_or_scan() {
    const VALUE: usize = 32 * 1024;
    let text = Field::new("s", DataType::Utf8, true).with_id(next_column_id());
    let bytes = Field::new("b", DataType::Binary, true).with_id(next_column_id());
    let long = |c: char| c.to_string().repeat(VALUE);
    let schema = Schema::new(vec![text.clone(), bytes.clone()]);
    let source = ProvenSource::new(
        schema.clone(),
        vec![],
        HashMap::from([
            (
                "s".to_string(),
                range(ScalarValue::Utf8(long('a')), ScalarValue::Utf8(long('z'))),
            ),
            (
                "b".to_string(),
                range(
                    ScalarValue::Binary(long('0').into_bytes()),
                    ScalarValue::Binary(long('9').into_bytes()),
                ),
            ),
        ]),
    );
    let catalog = HashMap::from([("t".to_string(), source as Arc<dyn TableSource>)]);
    let config = ExecutionConfig::default();
    let spec = TableScanSpec::new("t", schema);
    let aggs = vec![min(&text), max(&text), min(&bytes), max(&bytes)];
    let extrema = plan(spec, aggs, HashAggMode::Single);
    let within = |limit: usize| {
        let pool = MemoryPool::new(limit);
        let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(Arc::clone(&pool));
        let witnessed = witnessed(&extrema, &[], &ctx).unwrap();
        assert_eq!(pool.reserved_bytes(), 0);
        (witnessed, pool.peak_bytes())
    };
    // Too little memory for the values: the scan proceeds instead.
    assert_eq!(within(16 * 1024), (false, 0));
    // The four values, plus a second copy of one column while it is built. Holding the
    // values and the witness at once, or charging the witness twice, would not fit.
    let values = 4 * VALUE;
    let limit = values + 2 * VALUE + 16 * 1024;
    let (fits, peak) = within(limit);
    assert!(fits);
    assert!(peak >= values + 2 * VALUE && peak <= limit, "{peak}");
}

#[test]
fn grouping_extrema_answer_binary_columns() {
    let bytes = Field::new("b", DataType::Binary, true).with_id(next_column_id());
    let schema = Schema::new(vec![bytes.clone()]);
    let values = [vec![7, 0, 255], vec![], vec![7, 1]];
    let column = values
        .iter()
        .map(|v| ScalarValue::Binary(v.clone()))
        .collect::<Vec<_>>();
    let rows = RowVector::new_with_rows(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Binary, &column).unwrap()],
        3,
    )
    .unwrap();
    let proofs = HashMap::from([(
        "b".to_string(),
        range(ScalarValue::Binary(vec![]), ScalarValue::Binary(vec![7, 1])),
    )]);
    let source = ProvenSource::new(schema.clone(), vec![rows.clone()], proofs);
    let extrema = plan(
        TableScanSpec::new("t", schema.clone()),
        vec![min(&bytes), max(&bytes)],
        HashAggMode::Single,
    );
    let (row, profile) = run(&source, &extrema);
    assert_metadata_only(&source, &profile);
    // The same answer as the scan.
    let scanned = ProvenSource::new(schema, vec![rows], HashMap::new());
    let (expected, _) = run(&scanned, &extrema);
    assert_eq!(row, expected);
    assert_eq!(
        row,
        [ScalarValue::Binary(vec![]), ScalarValue::Binary(vec![7, 1])]
    );
}

#[test]
fn grouping_extrema_count_as_one_zero_byte_scan_in_tracked_progress() {
    let t = Table::new();
    let source = t.source(vec![t.rows()], t.proven());
    let config = ExecutionConfig {
        scan_byte_budget: ScanByteBudget::tracked(None),
        ..ExecutionConfig::default()
    };
    let catalog = HashMap::from([("t".to_string(), source.clone() as Arc<dyn TableSource>)]);
    let aggs = vec![min(&t.a), max(&t.a)];
    let extrema = plan(t.scan_of(&[&t.a]), aggs, HashAggMode::Single);
    extrema.register_scan_progress(&config.scan_byte_budget, &catalog);
    let (_, profile) = execute_with(source.clone(), &extrema, &config);
    assert_metadata_only(&source, &profile);
    assert_eq!(config.scan_byte_budget.scan_bytes(), (0, Some(0)));
}

#[test]
fn grouping_extrema_read_parquet_footers_for_one_and_two_phase_aggregates() {
    let dir = tempfile::tempdir().unwrap();
    let k = Field::new("k", DataType::Int64, true);
    let schema = Schema::new(vec![k]);
    let mut paths = Vec::new();
    for (file, values) in [[5, i64::MIN, 9], [i64::MAX, -3, 0]]
        .into_iter()
        .enumerate()
    {
        let vector = Vector::from_scalars(&DataType::Int64, &values.map(ScalarValue::Int64));
        let batch =
            RowVector::new_with_rows(Arc::new(schema.clone()), vec![vector.unwrap()], 3).unwrap();
        let path = dir.path().join(format!("part-{file}.parquet"));
        goose_io::write_parquet_file(&path, &schema, &[batch], 2).unwrap();
        paths.push(path);
    }
    let source: Arc<dyn TableSource> =
        Arc::new(goose_io::ParquetTableSource::open("t", paths).unwrap());
    let scan = TableScanSpec::new("t", source.schema().clone());
    let column = scan.schema.fields[0].clone();
    let config = ExecutionConfig::default().with_num_drivers(2);
    let aggs = || vec![min(&column), max(&column)];
    for extrema in [
        plan(scan.clone(), aggs(), HashAggMode::Single),
        two_phase(scan.clone(), aggs()),
    ] {
        let (rows, profile) = execute_with(Arc::clone(&source), &extrema, &config);
        let expected = vec![ScalarValue::Int64(i64::MIN), ScalarValue::Int64(i64::MAX)];
        assert_eq!(rows, [expected]);
        assert!(witness_node(&profile).is_some());
        assert_eq!(bytes_scanned(&profile), 0);
    }
}
