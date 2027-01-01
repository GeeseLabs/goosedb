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

use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col;
use goose_ir::lit;
use proptest::prelude::*;

use super::*;
use crate::layout_gen::Case;
use crate::layout_gen::Layout;
use crate::layout_gen::Operator;
use crate::layout_gen::arb_case;
use crate::layout_gen::columns;
use crate::layout_gen::compatible_schema;
use crate::layout_gen::config;

fn source(id: u64, schema: &Schema) -> P {
    P::ExchangeSource {
        exchange_id: id,
        schema: schema.clone(),
        has_filter_or_reduction: false,
        estimated_base_rows: None,
    }
}

fn join(left: P, right: P, keys: &[usize], kind: JoinType, asof: bool) -> P {
    let ls = left.schema();
    let rs = right.schema();
    let on = if kind == JoinType::Cross {
        vec![]
    } else {
        columns(&ls, keys)
            .into_iter()
            .zip(columns(&rs, keys))
            .collect()
    };
    let schema = Schema::new(kind.output_columns(
        ls.fields.clone(),
        rs.fields.iter().cloned(),
        |field| field.nullable = true,
    ));
    if asof {
        P::AsofJoin {
            left: Box::new(left),
            right: Box::new(right),
            join_type: AsofJoinType::Left,
            on,
            left_time: col(&ls.field(0).name),
            right_time: col(&rs.field(0).name),
            match_op: AsofMatchOp::GtEq,
            schema,
            output_projection: None,
        }
    } else {
        P::HashJoin {
            left: Box::new(left),
            right: Box::new(right),
            on,
            join_type: kind,
            filter: None,
            null_equals_null: vec![],
            build_side: Default::default(),
            output_projection: None,
            schema,
        }
    }
}

fn fragment(case: &Case, mut inputs: Vec<P>) -> P {
    let schema = &case.schema;
    let keys = columns(schema, &case.keys);
    match case.op {
        Operator::Join(kind) => {
            return join(inputs.remove(0), inputs.remove(0), &case.keys, kind, false);
        }
        Operator::Asof => {
            return join(
                inputs.remove(0),
                inputs.remove(0),
                &case.keys,
                JoinType::Left,
                true,
            );
        }
        Operator::Union => {
            return P::Union {
                inputs,
                schema: schema.clone(),
            };
        }
        _ => {}
    }
    let input = Box::new(inputs.remove(0));
    match case.op {
        Operator::Final => P::HashAgg {
            grouping_plan: Default::default(),
            input,
            group_exprs: keys,
            aggr_exprs: vec![],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Final,
            schema: Schema::new(case.keys.iter().map(|&i| schema.field(i).clone()).collect()),
        },
        Operator::Window => {
            let w = WindowExpr {
                partition_by: keys,
                order_by: vec![],
                func: WindowFunc::RowNumber,
                args: vec![],
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            };
            P::Window {
                input,
                schema: WindowExpr::stage_schema(std::slice::from_ref(&w), &["rn"], None, schema)
                    .unwrap(),
                window_exprs: vec![w],
                partition_limit: None,
                partial: false,
            }
        }
        Operator::Distinct => P::Distinct {
            input,
            partial: false,
        },
        Operator::Filter => P::Filter {
            input,
            predicate: lit(true),
        },
        Operator::Project => P::Project {
            input,
            exprs: schema.fields.iter().map(|f| col(&f.name)).collect(),
            schema: Schema::new(
                schema
                    .fields
                    .iter()
                    .map(|f| Field::new(format!("p{}", f.name), f.data_type.clone(), f.nullable))
                    .collect(),
            ),
        },
        Operator::Limit => P::Limit {
            input,
            skip: 0,
            fetch: Some(2),
        },
        Operator::Sort => P::Sort {
            input,
            exprs: vec![SortExpr::new(col(&schema.field(0).name), true, false)],
        },
        _ => unreachable!("handled multi-input operators above"),
    }
}

fn register(
    layouts: &Layouts,
    state: &StageExchanges<'_>,
    id: u64,
    schema: &Schema,
    layout: &Layout,
    workers: usize,
) {
    let part = layout
        .partition(schema, workers)
        .unwrap_or(Partitioning::RoundRobin(workers));
    layouts.publish(id, &part, &source(id, schema));
    if matches!(layout, Layout::Single) {
        state.single.lock().insert(id);
    }
}

proptest! {
    #![proptest_config(config())]
    #[test]
    fn layout_property_second_stage_validation_never_repairs_again(case in arb_case()) {
        let catalog=HashMap::new();
        let state=StageExchanges::new(&catalog,None);
        let mut layouts=Layouts::new(None,0);
        layouts.reject=false;
        let inputs=case.inputs.iter().enumerate().map(|(i,layout)|{
            let id=1000+i as u64;
            register(&layouts,&state,id,&case.schema,layout,case.workers);
            source(id,&case.schema)
        }).collect();
        let mut plan=fragment(&case,inputs);
        let mut repairs=vec![];
        layouts.check_fragment(&mut plan,case.workers,&state,&mut |_,_,p,_|{repairs.push(p); Ok(())}).unwrap();
        if case.workers==1 {prop_assert!(repairs.is_empty());}
        let first=plan.display_tree();
        layouts.reject=true;
        layouts.check_fragment(&mut plan,case.workers,&state,&mut |_,_,_,_| panic!("repeated repair")).unwrap();
        prop_assert_eq!(first,plan.display_tree());
    }

    #[test]
    fn layout_property_union_preserves_only_a_common_ordered_hash(
        case in arb_case(), same in any::<bool>(), replicated in any::<bool>()
    ) {
        let schema=&case.schema;
        let keys=if case.keys.is_empty(){vec![0]}else{case.keys};
        let left=Layout::Hash(keys.clone());
        let right=if same {left.clone()} else if replicated {Layout::Broadcast} else {Layout::RoundRobin};
        let catalog=HashMap::new();
        let state=StageExchanges::new(&catalog,None);
        let mut layouts=Layouts::new(None,0);
        layouts.reject=false;
        register(&layouts,&state,1000,schema,&left,case.workers);
        register(&layouts,&state,1001,schema,&right,case.workers);
        let mut union=P::Union {inputs:vec![source(1000,schema),source(1001,schema)],schema:schema.clone()};
        let mut repaired=Vec::new();
        let actual=layouts.check_fragment(&mut union,case.workers,&state,&mut |p,id,part,_|{
            let P::ExchangeSource{exchange_id,..}=p else {panic!("expected branch repair")};
            repaired.push((*exchange_id,id,part)); Ok(())
        }).unwrap();
        if case.workers==1 {
            prop_assert_eq!(actual,PhysicalLayout::Single);
            prop_assert!(repaired.is_empty());
        } else {
            let expected=if same {PhysicalLayout::from_partition(&left.partition(schema,case.workers).unwrap(),schema)} else {PhysicalLayout::Any};
            prop_assert_eq!(actual,expected);
            if !same && replicated {
                prop_assert_eq!(repaired.len(),1);
                let (source,id,part)=&repaired[0];
                prop_assert_eq!(*source,1001);
                prop_assert_eq!(part,&Partitioning::RoundRobin(case.workers));
                prop_assert!(state.single_reader_outputs.lock().contains(id));
            } else { prop_assert!(repaired.is_empty()); }
        }
    }

    #[test]
    fn layout_property_mirrored_and_permuted_join_uses_the_same_ownership(case in arb_case(),left_outer in any::<bool>()) {
        let schema=&case.schema;
        let other=compatible_schema(schema);
        let keys=if case.keys.is_empty(){vec![0]}else{case.keys.clone()};
        let mut reversed=keys.clone();
        reversed.reverse();
        for (left,right,kind) in [(schema,&other,if left_outer {JoinType::Left} else {JoinType::Inner}),
            (&other,schema,if left_outer {JoinType::Right} else {JoinType::Inner})] {
            for positions in [&keys,&reversed] {
                let layouts=Layouts::strict(None,0);
                let catalog=HashMap::new();
                let state=StageExchanges::new(&catalog,None);
                let matching=Layout::Hash(positions.clone());
                register(&layouts,&state,1000,left,&matching,case.workers);
                register(&layouts,&state,1001,right,&matching,case.workers);
                let p=join(source(1000,left),source(1001,right),&keys,kind,false);
                let check=|mut p:P| layouts.check_fragment(&mut p,case.workers,&state,&mut |_,_,_,_|panic!("debug dispatched"));
                prop_assert!(check(p.clone()).is_ok());
                if keys.len()>1 && case.workers>1 {
                    let mut wrong=positions.clone();
                    wrong.swap(0,1);
                    register(&layouts,&state,1001,right,&Layout::Hash(wrong),case.workers);
                    prop_assert!(check(p).is_err());
                }
            }
        }
    }
}

#[test]
fn mirrored_join_rejects_permuted_keys_in_release_and_debug() {
    let schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, false),
        Field::new("k1", DataType::Int64, false),
    ]);
    let other = compatible_schema(&schema);
    let keys = vec![1, 0];
    let layouts = Layouts::strict(None, 0);
    let catalog = HashMap::new();
    let state = StageExchanges::new(&catalog, None);
    register(
        &layouts,
        &state,
        1000,
        &schema,
        &Layout::Hash(keys.clone()),
        2,
    );
    register(&layouts, &state, 1001, &other, &Layout::Hash(vec![0, 1]), 2);
    let mut plan = join(
        source(1000, &schema),
        source(1001, &other),
        &keys,
        JoinType::Inner,
        false,
    );
    let err = layouts
        .check_fragment(&mut plan, 2, &state, &mut |_, _, _, _| {
            panic!("strict validation must reject permuted keys without dispatching")
        })
        .unwrap_err();
    assert!(err.message.contains("Join requires"), "{}", err.message);
}
