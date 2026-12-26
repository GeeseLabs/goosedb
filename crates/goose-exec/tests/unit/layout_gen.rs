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

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::Schema;
use proptest::prelude::*;
use proptest::test_runner::Config;
use proptest::test_runner::RngSeed;

pub(crate) fn config() -> Config {
    let mut config = Config::default();
    if matches!(config.rng_seed, RngSeed::Random) {
        config.rng_seed = RngSeed::Fixed(873_196);
    }
    config
}

#[derive(Clone, Debug)]
pub(crate) enum Layout {
    Any,
    Single,
    Broadcast,
    RoundRobin,
    Hash(Vec<usize>),
}

pub(crate) fn columns(schema: &Schema, keys: &[usize]) -> Vec<Expr> {
    keys.iter()
        .map(|&i| goose_ir::col_ref(schema.field(i)))
        .collect()
}

impl Layout {
    pub(crate) fn partition(&self, schema: &Schema, workers: usize) -> Option<Partitioning> {
        Some(match self {
            Self::Any => return None,
            Self::Single => Partitioning::Single,
            Self::Broadcast => Partitioning::Broadcast,
            Self::RoundRobin => Partitioning::RoundRobin(workers),
            Self::Hash(keys) => Partitioning::Hash(columns(schema, keys), workers),
        })
    }
}

pub(crate) fn arb_schema() -> impl Strategy<Value = Schema> {
    let ty = prop_oneof![
        Just(DataType::Int32),
        Just(DataType::Int64),
        (0i8..=4).prop_map(|s| DataType::Decimal(14, s)),
        Just(DataType::Utf8),
        Just(DataType::Date32)
    ];
    prop::collection::vec((ty, any::<bool>()), 1..=5).prop_map(|cols| {
        Schema::new(
            cols.into_iter()
                .enumerate()
                .map(|(i, (ty, nullable))| {
                    Field::new(format!("c{i}"), ty, nullable).with_id(goose_ir::next_column_id())
                })
                .collect(),
        )
    })
}

pub(crate) fn compatible_schema(schema: &Schema) -> Schema {
    Schema::new(
        schema
            .fields
            .iter()
            .map(|f| {
                let ty = match &f.data_type {
                    DataType::Int32 => DataType::Int64,
                    DataType::Int64 => DataType::Int32,
                    DataType::Decimal(p, s) => DataType::Decimal(p + 1, (s + 1) % 5),
                    ty => ty.clone(),
                };
                Field::new(f.name.clone(), ty, f.nullable).with_id(goose_ir::next_column_id())
            })
            .collect(),
    )
}

/// Keep keys unique while preserving their generated order; shrinking the vector
/// can remove any key and shrinking a column index moves it toward column zero.
pub(crate) fn arb_keys(width: usize) -> impl Strategy<Value = Vec<usize>> {
    prop::collection::vec(0..width, 1..=width).prop_map(move |mut keys| {
        let mut seen = vec![false; width];
        keys.retain(|&k| !std::mem::replace(&mut seen[k], true));
        keys
    })
}

pub(crate) fn arb_layout(width: usize) -> impl Strategy<Value = Layout> {
    prop_oneof![1=>Just(Layout::Any), 1=>Just(Layout::Single), 1=>Just(Layout::Broadcast),
        1=>Just(Layout::RoundRobin), 4=>arb_keys(width).prop_map(Layout::Hash)]
}

#[derive(Clone, Debug)]
pub(crate) enum Operator {
    Final,
    Window,
    Distinct,
    Filter,
    Project,
    Limit,
    Sort,
    Join(JoinType),
    Asof,
    Union,
}

#[derive(Clone, Debug)]
pub(crate) struct Case {
    pub schema: Schema,
    pub workers: usize,
    pub op: Operator,
    pub keys: Vec<usize>,
    pub inputs: Vec<Layout>,
}

pub(crate) fn arb_case() -> impl Strategy<Value = Case> {
    let workers = prop::sample::select(vec![1, 2, 3, 4, 8]);
    let op = prop_oneof![
        Just(Operator::Final),
        Just(Operator::Window),
        Just(Operator::Distinct),
        Just(Operator::Filter),
        Just(Operator::Project),
        Just(Operator::Limit),
        Just(Operator::Sort),
        prop::sample::select(vec![
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::Cross
        ])
        .prop_map(Operator::Join),
        Just(Operator::Asof),
        Just(Operator::Union),
    ];
    (arb_schema(), workers, op).prop_flat_map(|(schema, workers, op)| {
        let width = schema.len();
        let inputs = match op {
            Operator::Join(_) | Operator::Asof => 2..=2,
            Operator::Union => 2..=4,
            _ => 1..=1,
        };
        (
            prop::collection::vec(arb_layout(width), inputs),
            arb_keys(width),
            any::<bool>(),
        )
            .prop_map(move |(inputs, mut keys, global)| {
                if global && matches!(op, Operator::Window | Operator::Final) {
                    keys.clear();
                }
                Case {
                    schema: schema.clone(),
                    workers,
                    op: op.clone(),
                    keys,
                    inputs,
                }
            })
    })
}
