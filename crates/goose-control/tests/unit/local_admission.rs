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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_control::local_admission::*;
use goose_ir::AggFunc;
use goose_ir::Expr;
use goose_ir::LogicalPlan;

#[test]
fn global_aggregate_admission_tracks_growing_state() {
    let input = LogicalPlan::empty(goose_ir::Schema::empty());
    let aggregate = |func, distinct| LogicalPlan::Aggregate {
        input: Box::new(input.clone()),
        default_groups: Vec::new(),
        group_exprs: Vec::new(),
        grouping_sets: Vec::new(),
        aggr_exprs: vec![Expr::Aggregate {
            func,
            distinct,
            args: vec![],
            order_by: vec![],
            filter: None,
            data_type: goose_ir::DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        schema: goose_ir::Schema::empty(),
    };
    assert!(!materializes(&aggregate(AggFunc::Sum, false)));
    assert!(materializes(&aggregate(AggFunc::Count, true)));
    for func in [
        AggFunc::Median,
        AggFunc::PercentileCont,
        AggFunc::StringAgg,
        AggFunc::ArrayAgg,
        AggFunc::Mode,
        AggFunc::PercentileDisc,
    ] {
        assert!(materializes(&aggregate(func, false)));
    }
    let union_all = LogicalPlan::Union {
        inputs: vec![input.clone(), input],
        schema: goose_ir::Schema::empty(),
    };
    assert!(!materializes(&union_all));
    assert!(materializes(&LogicalPlan::Sort {
        input: Box::new(union_all),
        exprs: vec![],
    }));
}

#[test]
fn fitting_requests_share_capacity_and_waiters_can_cancel() {
    let admission = Arc::new(LocalAdmission::default());
    let a = admission
        .clone()
        .wait(100, 60, Default::default(), None)
        .unwrap();
    let b = admission
        .clone()
        .wait(100, 40, Default::default(), None)
        .unwrap();
    let cancel = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| {
            admission
                .clone()
                .wait(100, 30, Default::default(), Some(&cancel))
        });
        cancel.store(true, Ordering::Release);
        assert!(waiting.join().unwrap().is_err());
    });
    drop(a);
    let _c = admission
        .clone()
        .wait(100, 60, Default::default(), None)
        .unwrap();
    drop(b);
}
