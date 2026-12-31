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

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::lit;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use super::*;
use crate::distributed::cluster::Coordinator;
use crate::distributed::cluster::WorkerNode;

fn i32_batch(schema: &Arc<Schema>, cols: &[Vec<Option<i32>>]) -> RowVector {
    let vecs = cols
        .iter()
        .map(|vals| {
            let scalars: Vec<ScalarValue> = vals
                .iter()
                .map(|v| v.map_or(ScalarValue::Null(DataType::Int32), ScalarValue::Int32))
                .collect();
            Vector::from_scalars(&DataType::Int32, &scalars).unwrap()
        })
        .collect();
    RowVector::new(Arc::clone(schema), vecs).unwrap()
}

fn build_stacked_plan(
    cand_schema: &Schema,
    wit_schema: &Schema,
    inner_jt: JoinType,
    outer_jt: JoinType,
    inner_op: BinaryOp,
    outer_op: BinaryOp,
    width: usize,
) -> PhysicalPlan {
    let cand_scan = PhysicalPlan::Scan {
        spec: TableScanSpec {
            table_name: "candidates".into(),
            schema: cand_schema.clone(),
            projection: None,
            scan_fields: Vec::new(),
            filter_scan_fields: Vec::new(),
            filters: vec![],
            limit: None,
            key_sets: Vec::new(),
        },
    };
    let cand_ex = PhysicalPlan::Exchange {
        input: Box::new(cand_scan),
        partitioning: Partitioning::Hash(vec![col_ref(cand_schema.field(0))], width),
    };

    let make_wit_right = |with_flag_filter: bool, key_name: &str, val_name: &str| {
        let mut base = PhysicalPlan::Scan {
            spec: TableScanSpec {
                table_name: "witness".into(),
                schema: wit_schema.clone(),
                projection: Some(if with_flag_filter {
                    vec![0, 1, 2]
                } else {
                    vec![0, 1]
                }),
                scan_fields: Vec::new(),
                filter_scan_fields: Vec::new(),
                filters: vec![],
                limit: None,
                key_sets: Vec::new(),
            },
        };
        if with_flag_filter {
            base = PhysicalPlan::Filter {
                input: Box::new(base),
                predicate: binary(col_ref(wit_schema.field(2)), BinaryOp::Gt, lit(0i32)),
            };
        }
        let rk = Field::new(key_name, DataType::Int32, false).with_id(next_column_id());
        let rv = Field::new(val_name, DataType::Int32, true).with_id(next_column_id());
        let proj_schema = Schema::new(vec![rk.clone(), rv]);
        let proj = PhysicalPlan::Project {
            input: Box::new(base),
            exprs: vec![col_ref(wit_schema.field(0)), col_ref(wit_schema.field(1))],
            schema: proj_schema.clone(),
        };
        let ex = PhysicalPlan::Exchange {
            input: Box::new(proj),
            partitioning: Partitioning::Hash(vec![col_ref(&rk)], width),
        };
        (ex, proj_schema)
    };

    let (inner_right, inner_r_schema) = make_wit_right(true, "rk_anti", "rv_anti");
    let inner = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(cand_ex),
        right: Box::new(inner_right),
        join_type: inner_jt,
        on: vec![(
            col_ref(cand_schema.field(0)),
            col_ref(inner_r_schema.field(0)),
        )],
        null_equals_null: vec![false],
        filter: Some(binary(
            col_ref(cand_schema.field(1)),
            inner_op,
            col_ref(inner_r_schema.field(1)),
        )),
        schema: cand_schema.clone(),
        output_projection: None,
    };

    let (outer_right, outer_r_schema) = make_wit_right(false, "rk_semi", "rv_semi");
    PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(inner),
        right: Box::new(outer_right),
        join_type: outer_jt,
        on: vec![(
            col_ref(cand_schema.field(0)),
            col_ref(outer_r_schema.field(0)),
        )],
        null_equals_null: vec![false],
        filter: Some(binary(
            col_ref(cand_schema.field(1)),
            outer_op,
            col_ref(outer_r_schema.field(1)),
        )),
        schema: Schema::new(vec![cand_schema.field(2).clone()]),
        output_projection: Some((vec![2], vec![])),
    }
}

fn collect_i32_col(batches: &[RowVector]) -> Vec<Option<i32>> {
    let mut out = Vec::new();
    for b in batches {
        let dense = b.compact();
        for r in 0..dense.num_rows {
            out.push(match dense.get_row(r)[0] {
                ScalarValue::Int32(v) => Some(v),
                ScalarValue::Null(_) => None,
                ref other => panic!("unexpected scalar {other:?}"),
            });
        }
    }
    out.sort();
    out
}

#[test]
fn stacked_witness_fuses_semi_and_anti_and_preserves_nulls_and_anti_anti_over_tcp() {
    let cand_schema = Arc::new(Schema::new(vec![
        Field::new("ck", DataType::Int32, true).with_id(next_column_id()),
        Field::new("cv", DataType::Int32, true).with_id(next_column_id()),
        Field::new("cid", DataType::Int32, false).with_id(next_column_id()),
    ]));
    let wit_schema = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false).with_id(next_column_id()),
        Field::new("wv", DataType::Int32, true).with_id(next_column_id()),
        Field::new("wflag", DataType::Int32, false).with_id(next_column_id()),
    ]));

    // Candidates:
    // cid=1: k=1, v=10 -> witness has (1,10,0), (1,20,0) => semi(unfiltered, !=) TRUE,
    // anti(flag>0, !=) TRUE => KEEP cid=2: k=2, v=10 -> witness has (2,10,0), (2,20,1)
    // => semi TRUE, anti FALSE => DROP cid=3: k=3, v=10 -> witness has (3,10,0) only
    // => semi FALSE, anti TRUE => DROP (for semi+anti), KEEP (for anti+anti)
    // cid=4: k=4, v=10 -> no witness rows               => semi FALSE, anti TRUE => DROP (for
    // semi+anti), KEEP (for anti+anti) cid=5: k=1, v=NULL -> NULL <> wv is UNKNOWN
    // => semi FALSE, anti TRUE => DROP (for semi+anti), KEEP (for anti+anti)
    // cid=6: k=NULL, v=10 -> NULL = wk never matches    => semi FALSE, anti TRUE => DROP (for
    // semi+anti), KEEP (for anti+anti) cid=7: k=5, v=10 -> witness has
    // (5,NULL,1),(5,20,0)=> semi TRUE, anti TRUE (NULL ignored) => KEEP
    let cand_batch = i32_batch(
        &cand_schema,
        &[
            vec![Some(1), Some(2), Some(3), Some(4), Some(1), None, Some(5)],
            vec![
                Some(10),
                Some(10),
                Some(10),
                Some(10),
                None,
                Some(10),
                Some(10),
            ],
            vec![
                Some(1),
                Some(2),
                Some(3),
                Some(4),
                Some(5),
                Some(6),
                Some(7),
            ],
        ],
    );

    // Pad witness table above 4,096 rows (high ratio > 8x vs 7 candidates) so fusion triggers.
    let mut wk = vec![
        Some(1),
        Some(1),
        Some(2),
        Some(2),
        Some(3),
        Some(5),
        Some(5),
    ];
    let mut wv = vec![
        Some(10),
        Some(20),
        Some(10),
        Some(20),
        Some(10),
        None,
        Some(20),
    ];
    let mut wflag = vec![
        Some(0),
        Some(0),
        Some(0),
        Some(1),
        Some(0),
        Some(1),
        Some(0),
    ];
    for i in 100..5_000 {
        wk.push(Some(i));
        wv.push(Some(i % 7));
        wflag.push(Some(i % 2));
    }
    let wit_batch = i32_batch(&wit_schema, &[wk, wv, wflag]);

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "candidates".into(),
        Arc::new(MemoryTableSource::new(
            "candidates",
            cand_schema.as_ref().clone(),
            vec![cand_batch],
        )),
    );
    catalog.insert(
        "witness".into(),
        Arc::new(MemoryTableSource::new(
            "witness",
            wit_schema.as_ref().clone(),
            vec![wit_batch],
        )),
    );

    use std::collections::BTreeSet;
    use std::sync::Mutex;

    static STAGES: Mutex<Vec<(String, u64)>> = Mutex::new(Vec::new());
    fn record_stage(job: &str, _exec_id: u64, event: goose_exec::config::DispatchEvent<'_>) {
        if let goose_exec::config::DispatchEvent::Fragment { stage, .. } = event {
            STAGES.lock().unwrap().push((job.into(), stage));
        }
    }
    let stage_count = |job_tag: &str| -> usize {
        STAGES
            .lock()
            .unwrap()
            .iter()
            .filter(|(j, _)| j == job_tag)
            .map(|&(_, s)| s)
            .collect::<BTreeSet<_>>()
            .len()
    };

    let mut workers = Vec::new();
    let mut addrs = Vec::new();
    for _ in 0..2 {
        let w = WorkerNode::start(
            "127.0.0.1:0",
            ExecutionConfig::default().with_num_drivers(2),
        )
        .unwrap();
        addrs.push(w.addr().to_string());
        workers.push(w);
    }
    let coord = Coordinator::default();
    let mut cfg = ExecutionConfig::default().with_num_drivers(2);
    cfg.execution_mode = goose_exec::config::ExecutionMode::DistributedTcp {
        worker_addrs: addrs,
    };

    // Case 1: LeftSemi(unfiltered, !=) over LeftAnti(flag>0, !=).
    // Without fusion this executes 5+ stages across two separate witness scans.
    // With stacked witness fusion it executes 4 stages total (cand, fused wit, consumer, root).
    let job_sa = "job_sa";
    STAGES.lock().unwrap().retain(|(j, _)| j != job_sa);
    cfg.dispatch_observer = Some(goose_exec::config::DispatchObserver {
        job: job_sa.into(),
        emit: record_stage,
    });
    let plan_sa = PhysicalPlan::Exchange {
        input: Box::new(build_stacked_plan(
            &cand_schema,
            &wit_schema,
            JoinType::LeftAnti,
            JoinType::LeftSemi,
            BinaryOp::NotEq,
            BinaryOp::NotEq,
            2,
        )),
        partitioning: Partitioning::Single,
    };
    let (batches, _) = coord.execute_plan(&plan_sa, &cfg, &catalog).unwrap();
    assert_eq!(collect_i32_col(&batches), vec![Some(1), Some(7)]);
    assert_eq!(
        stage_count(job_sa),
        4,
        "stacked LeftSemi+LeftAnti must fuse into 4 stages (cand, fused witness, consumer, root)"
    );

    // Case 2: LeftAnti(unfiltered, !=) over LeftAnti(flag>0, !=) — exercises JoinType::Left
    // preservation for unmatched keys (cid=4), NULL keys (cid=6), and NULL left values (cid=5).
    let job_aa = "job_aa";
    STAGES.lock().unwrap().retain(|(j, _)| j != job_aa);
    cfg.dispatch_observer = Some(goose_exec::config::DispatchObserver {
        job: job_aa.into(),
        emit: record_stage,
    });
    let plan_aa = PhysicalPlan::Exchange {
        input: Box::new(build_stacked_plan(
            &cand_schema,
            &wit_schema,
            JoinType::LeftAnti,
            JoinType::LeftAnti,
            BinaryOp::NotEq,
            BinaryOp::NotEq,
            2,
        )),
        partitioning: Partitioning::Single,
    };
    let (batches_aa, _) = coord.execute_plan(&plan_aa, &cfg, &catalog).unwrap();
    assert_eq!(
        collect_i32_col(&batches_aa),
        vec![Some(3), Some(4), Some(5), Some(6)]
    );
    assert_eq!(
        stage_count(job_aa),
        4,
        "stacked LeftAnti+LeftAnti must fuse into 4 stages"
    );

    // Case 3: Ordered inequality (< and <) on LeftSemi + LeftAnti.
    let job_lt = "job_lt";
    STAGES.lock().unwrap().retain(|(j, _)| j != job_lt);
    cfg.dispatch_observer = Some(goose_exec::config::DispatchObserver {
        job: job_lt.into(),
        emit: record_stage,
    });
    let plan_lt = PhysicalPlan::Exchange {
        input: Box::new(build_stacked_plan(
            &cand_schema,
            &wit_schema,
            JoinType::LeftAnti,
            JoinType::LeftSemi,
            BinaryOp::Lt,
            BinaryOp::Lt,
            2,
        )),
        partitioning: Partitioning::Single,
    };
    let (batches_lt, _) = coord.execute_plan(&plan_lt, &cfg, &catalog).unwrap();
    assert_eq!(collect_i32_col(&batches_lt), vec![Some(1), Some(7)]);
    assert_eq!(stage_count(job_lt), 4);

    // Case 4: Guard — when candidates are NOT selective (< 8x smaller than witness), fusion
    // must decline cleanly and still produce exact results via ordinary two-scan execution.
    let mut dense_catalog = catalog.clone();
    let mut ck = Vec::with_capacity(1_000);
    let mut cv = Vec::with_capacity(1_000);
    let mut cid = Vec::with_capacity(1_000);
    for i in 0..1_000 {
        ck.push(Some(if i < 7 {
            [1, 2, 3, 4, 1, 100, 5][i]
        } else {
            200 + i as i32
        }));
        cv.push(Some(10));
        cid.push(Some(i as i32 + 1));
    }
    dense_catalog.insert(
        "candidates".into(),
        Arc::new(MemoryTableSource::new(
            "candidates",
            cand_schema.as_ref().clone(),
            vec![i32_batch(&cand_schema, &[ck, cv, cid])],
        )),
    );
    let job_unselective = "job_unselective";
    STAGES.lock().unwrap().retain(|(j, _)| j != job_unselective);
    cfg.dispatch_observer = Some(goose_exec::config::DispatchObserver {
        job: job_unselective.into(),
        emit: record_stage,
    });
    let (batches_unsel, _) = coord.execute_plan(&plan_sa, &cfg, &dense_catalog).unwrap();
    assert!(
        stage_count(job_unselective) >= 5,
        "unselective candidate table (1000 vs 4907 rows < 8x) must not trigger stacked witness fusion"
    );
    let got_unsel = collect_i32_col(&batches_unsel);
    assert!(got_unsel.contains(&Some(1)));
    assert!(!got_unsel.contains(&Some(2)));

    drop(workers);
}
