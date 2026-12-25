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

use goose_dataframe::SessionContext;

use super::*;

#[test]
fn scan_composes_existing_projection_in_output_order() {
    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
        Field::new("z", DataType::Int64, true),
    ]);
    let mut spec = TableScanSpec::new("t", schema.clone());
    spec.projection = Some(vec![0, 2]);
    let mut input = PhysicalPlan::Scan { spec };
    let output = schema.project(&[2, 0]).unwrap();
    assert!(absorb_project(&mut input, &[col("z"), col("x")], &output));
    assert_eq!(input.schema(), output);
}

fn scan_join(predicate: &str) -> (String, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("items.csv");
    std::fs::write(&path, "id,v,x,y\n1,10,2,3\n1,20,4,2\n2,30,3,2\n").unwrap();
    let scan = format!("read_csv('{}')", path.display());
    let ctx = SessionContext::new();
    let run = |prefix: &str, source: &str| {
        let sql = format!(
            "{prefix} SELECT a.v, b.v FROM {source} a JOIN {source} b ON a.id = b.id
             WHERE {predicate} ORDER BY a.v, b.v"
        );
        let logical = ctx.query_logical_plan(&sql).unwrap();
        let plan = ctx.physical_query_plan(&logical).unwrap();
        let (batches, _) = ctx.execute_physical(&plan).unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let batch = batch.compact();
            rows.extend((0..batch.num_rows).map(|i| batch.get_row(i)));
        }
        (plan.display_tree(), rows)
    };
    let (direct, expected) = run("", &scan);
    let (inlined, rows) = run(&format!("WITH src AS (SELECT * FROM {scan})"), "src");
    assert!(!expected.is_empty());
    assert_eq!(rows, expected);
    (inlined, direct)
}

#[test]
fn repeated_scan_cte_matches_direct_scans() {
    for predicate in ["b.v > 12", "b.v > a.v"] {
        let (inlined, direct) = scan_join(predicate);
        assert!(!inlined.contains("ProjectExec"), "{inlined}");
        assert_eq!(inlined, direct);
    }
}

#[test]
fn residual_filter_keeps_predicate_columns_until_projection() {
    let (plan, _) = scan_join("b.x > b.y");
    assert!(
        plan.contains("ProjectExec: [id, v]\n      └─ FilterExec: (x > y)"),
        "{plan}"
    );
}

fn cte_layout(first: &str) -> Schema {
    Schema::new(vec![
        Field::new(first, DataType::Int64, false).with_id(next_column_id()),
        Field::new("v", DataType::Int64, false).with_id(next_column_id()),
    ])
}

fn restored_cte_input(
    shared: Schema,
    consumer: impl FnOnce(Box<PhysicalPlan>) -> PhysicalPlan,
) -> PhysicalPlan {
    let mut plan = consumer(Box::new(PhysicalPlan::CteRef {
        id: 1,
        schema: shared.project(&[1]).unwrap(),
        partitioning: None,
    }));
    restore_cte_layouts(
        &mut plan,
        &HashMap::from([(
            1,
            RestoredCteLayout {
                original: shared.clone(),
                shared,
                consumer_slots: HashMap::new(),
            },
        )]),
    );
    plan
}

#[test]
fn project_composes_with_restored_cte_layout() {
    let shared = cte_layout("unused");
    let plan = restored_cte_input(shared.clone(), |input| PhysicalPlan::Project {
        input,
        exprs: vec![col("v")],
        schema: Schema::new(vec![Field::new("out", DataType::Int64, false)]),
    });
    let PhysicalPlan::Project {
        input,
        exprs,
        schema,
    } = plan
    else {
        panic!("expected the renamed output");
    };
    assert!(matches!(*input, PhysicalPlan::CteRef { .. }));
    assert_eq!(exprs, vec![col_ref(shared.field(1))]);
    assert_eq!(schema.field(0).name, "out");
}

fn aggregate_cte(shared: Schema, mode: HashAggMode) -> PhysicalPlan {
    restored_cte_input(shared, |input| PhysicalPlan::HashAgg {
        input,
        mode,
        group_exprs: vec![],
        aggr_exprs: vec![goose_ir::sum(col("v"))],
        default_groups: vec![],
        default_key_positions: vec![],
        schema: Schema::new(vec![Field::new("total", DataType::Int64, true)]),
    })
}

#[test]
fn raw_aggregate_reads_restored_cte_directly() {
    let shared = cte_layout("unused");
    for mode in [HashAggMode::Single, HashAggMode::Partial] {
        let PhysicalPlan::HashAgg { input, .. } = aggregate_cte(shared.clone(), mode) else {
            unreachable!();
        };
        assert!(matches!(*input, PhysicalPlan::CteRef { .. }));
        assert_eq!(input.schema(), shared);
    }
}

#[test]
fn restored_cte_keeps_projection_for_ambiguous_aggregate_argument() {
    let shared = cte_layout("v");
    let PhysicalPlan::HashAgg { input, .. } = aggregate_cte(shared.clone(), HashAggMode::Single)
    else {
        unreachable!();
    };
    let PhysicalPlan::Project { input, exprs, .. } = *input else {
        panic!("bare v must still bind to the second column");
    };
    assert!(matches!(*input, PhysicalPlan::CteRef { .. }));
    assert_eq!(exprs, vec![col_ref(shared.field(1))]);
}

#[test]
fn expand_checks_all_projections_against_restored_cte() {
    for first in ["unused", "v"] {
        let shared = cte_layout(first);
        let plan = restored_cte_input(shared.clone(), |input| PhysicalPlan::Expand {
            input,
            projections: vec![vec![col_ref(shared.field(1))], vec![col("v")]],
            schema: shared.project(&[1]).unwrap(),
        });
        let PhysicalPlan::Expand { input, .. } = plan else {
            unreachable!();
        };
        assert_eq!(matches!(*input, PhysicalPlan::CteRef { .. }), first != "v");
    }
}

struct FilteringSource(Schema);

impl TableSource for FilteringSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        "t"
    }
    fn schema(&self) -> &Schema {
        &self.0
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        None
    }
    fn supports_unprojected_filters(&self) -> bool {
        true
    }
    fn plan_morsels(
        &self,
        _: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<goose_io::IoMorsel>, goose_io::ScanPlanStats), goose_io::IoError> {
        unreachable!()
    }
    fn read_morsel(
        &self,
        _: &goose_io::IoMorsel,
        _: usize,
    ) -> exn::Result<Vec<goose_vector::RowVector>, goose_io::IoError> {
        unreachable!()
    }
}

#[test]
fn shared_union_prunes_filter_columns_and_aligns_each_consumer() {
    let fields = |names: &[&str]| {
        Schema::new(
            names
                .iter()
                .map(|&n| Field::new(n, DataType::Int64, false).with_id(goose_ir::next_column_id()))
                .collect(),
        )
    };
    let schema = fields(&["key", "val", "hidden"]);
    let branch = |names: &[&str]| {
        let branch_schema = fields(names);
        let mut spec = TableScanSpec::new("t", branch_schema.clone());
        spec.filters
            .push(goose_ir::is_not_null(col_ref(branch_schema.field(2))));
        PhysicalPlan::Scan { spec }
    };
    let project = |i| PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::CteRef {
            id: 1,
            schema: schema.clone(),
            partitioning: None,
        }),
        exprs: vec![col_ref(schema.field(i))],
        schema: fields(&["out"]),
    };
    let mut plan = PhysicalPlan::WithCtes {
        ctes: vec![PhysicalCteDef {
            id: 1,
            plan: PhysicalPlan::Union {
                inputs: vec![branch(&["a", "b", "c"]), branch(&["b", "a", "d"])],
                schema: schema.clone(),
            },
        }],
        body: Box::new(PhysicalPlan::Union {
            inputs: vec![project(0), project(1)],
            schema: fields(&["out"]),
        }),
    };
    let catalog = HashMap::from([(
        "t".into(),
        Arc::new(FilteringSource(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let required = all_field_keys(&plan.schema());
    prune_join_outputs(&mut plan, &required, &catalog);
    let mut refs = 0;
    plan.visit(&mut |p| match p {
        PhysicalPlan::Scan { spec } => {
            assert_eq!(spec.projection, Some(vec![0, 1]));
            assert_eq!(spec.filters.len(), 1);
        }
        PhysicalPlan::CteRef { schema: actual, .. } => {
            refs += 1;
            assert_eq!(actual, &schema.project(&[0, 1]).unwrap());
        }
        _ => {}
    });
    assert_eq!(refs, 2);
}
