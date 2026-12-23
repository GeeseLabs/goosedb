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

use datasketches::uddsketch::UddSketch;
use goose_exec::test_utils::operators::hash_agg::extended::ExtendedAgg;
use goose_exec::test_utils::operators::hash_agg::slot::AggSpec;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;

use super::mix;

const ROWS: usize = 100_000;
const PARTITIONS: usize = 16;
const QUANTILES: [f64; 11] = [
    0.0, 1e-5, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99, 0.99999, 1.0,
];

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 += 1;
        mix(self.0)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1_u64 << 53) as f64
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i + 1));
        }
    }
}

fn spec(q: f64) -> AggSpec {
    let schema = Schema::new(vec![Field::new("v", DataType::Float64, true)]);
    let expr = Expr::Aggregate {
        func: AggFunc::ApproxQuantile,
        args: vec![col("v"), lit(q)],
        order_by: vec![],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type: DataType::Float64,
    };
    AggSpec::from_expr(&expr, &schema).unwrap()
}

/// Negatives, signed zeros, subnormals, huge magnitudes, skew, NULLs, NaNs and infinities.
fn dataset(random: &mut Random) -> Vec<ScalarValue> {
    (0..ROWS)
        .map(|_| {
            let unit = random.unit();
            ScalarValue::Float64(match random.below(20) {
                0 => return ScalarValue::Null(DataType::Float64),
                1 => 0.0,
                2 => -0.0,
                3 => f64::from_bits(1 + random.next() % ((1 << 52) - 1)),
                4 => -f64::from_bits(1 + random.next() % 1000),
                5 => f64::MAX * unit,
                6 => -f64::MAX * unit,
                7 => 7.25,
                8 => [f64::NAN, f64::INFINITY, f64::NEG_INFINITY][random.below(3)],
                9 | 10 => (unit * 1400.0 - 700.0).exp(),
                11..=13 => (unit * 1000.0).powi(3),
                _ => -100.0 * unit,
            })
        })
        .collect()
}

fn aggregate<'a>(spec: &AggSpec, rows: impl IntoIterator<Item = &'a ScalarValue>) -> ExtendedAgg {
    let mut state = ExtendedAgg::new(spec);
    rows.into_iter().for_each(|value| state.add(value, None));
    state
}

fn partial(spec: &AggSpec, state: &ExtendedAgg) -> Vec<u8> {
    match state.partial(spec).unwrap().as_slice() {
        [ScalarValue::Binary(bytes)] => bytes.clone(),
        other => panic!("unexpected partial state {other:?}"),
    }
}

fn answers(state: &[u8]) -> [u64; QUANTILES.len()] {
    QUANTILES.map(|q| {
        let spec = spec(q);
        let mut last = ExtendedAgg::new(&spec);
        last.merge_partial(ScalarValue::Binary(state.to_vec()), None)
            .unwrap();
        match last.finish(&DataType::Float64).unwrap() {
            ScalarValue::Float64(value) => value.to_bits(),
            other => panic!("unexpected quantile {other:?}"),
        }
    })
}

/// Merges in memory between drivers, or through the serialized state between stages.
fn merged(
    spec: &AggSpec,
    mut left: ExtendedAgg,
    right: &ExtendedAgg,
    encoded: bool,
) -> ExtendedAgg {
    if encoded {
        left.merge_partial(ScalarValue::Binary(partial(spec, right)), None)
            .unwrap();
    } else {
        left.merge(right);
    }
    left
}

fn merge_tree(
    spec: &AggSpec,
    mut parts: Vec<ExtendedAgg>,
    shape: usize,
    random: &mut Random,
) -> ExtendedAgg {
    match shape {
        // Left fold.
        0 => {
            let first = parts.remove(0);
            parts
                .iter()
                .fold(first, |acc, part| merged(spec, acc, part, false))
        }
        // Right fold.
        1 => {
            let last = parts.pop().unwrap();
            parts
                .into_iter()
                .rfold(last, |acc, part| merged(spec, part, &acc, true))
        }
        // Balanced tree.
        2 => {
            while parts.len() > 1 {
                parts = parts
                    .chunks(2)
                    .map(|pair| match pair {
                        [left, right] => merged(spec, left.clone(), right, false),
                        rest => rest[0].clone(),
                    })
                    .collect();
            }
            parts.remove(0)
        }
        // Random tree.
        _ => {
            while parts.len() > 1 {
                let left = parts.swap_remove(random.below(parts.len()));
                let index = random.below(parts.len());
                parts[index] = merged(spec, left, &parts[index], random.below(2) == 0);
            }
            parts.remove(0)
        }
    }
}

#[test]
fn approx_quantile_gives_the_same_bits_for_every_partitioning_and_merge_order() {
    let mut random = Random(0x517e);
    let rows = dataset(&mut random);
    let spec = spec(0.99);
    let state = partial(&spec, &aggregate(&spec, &rows));
    let expected = answers(&state);
    // The input overflows the bucket budget, so partial states collapse at different times.
    let collapses = |state: &[u8]| UddSketch::deserialize(state).unwrap().num_collapses();
    assert!(collapses(&state) > 0);
    let mut mixed_levels = false;

    for permutation in 0..20 {
        // Uneven partitions, the last one empty, in a fresh assignment each time.
        let mut parts = vec![Vec::new(); PARTITIONS];
        for value in &rows {
            let index = random
                .below(PARTITIONS - 1)
                .min(random.below(PARTITIONS - 1));
            parts[index].push(value);
        }
        parts.iter_mut().for_each(|part| random.shuffle(part));
        let mut parts: Vec<_> = parts
            .into_iter()
            .map(|part| aggregate(&spec, part))
            .collect();
        mixed_levels |= parts
            .iter()
            .any(|part| collapses(&partial(&spec, part)) < collapses(&state));
        random.shuffle(&mut parts);
        let result = merge_tree(&spec, parts, permutation % 4, &mut random);
        let result = partial(&spec, &result);
        assert_eq!(result, state, "permutation {permutation}");
        assert_eq!(answers(&result), expected, "permutation {permutation}");
    }
    assert!(
        mixed_levels,
        "every partition collapsed as far as the whole"
    );
}

#[test]
fn approx_quantile_rejects_foreign_and_damaged_states() {
    let spec = spec(0.5);
    let values = [-3.0, 0.0, 8.0].map(ScalarValue::Float64);
    let valid = partial(&spec, &aggregate(&spec, &values));
    let merge = |bytes: &[u8]| {
        ExtendedAgg::new(&spec).merge_partial(ScalarValue::Binary(bytes.to_vec()), None)
    };
    merge(&valid).unwrap();
    for len in 0..valid.len() {
        assert!(merge(&valid[..len]).is_err(), "length {len}");
    }
    // A sketch built with other parameters has an incompatible grid.
    for (max_buckets, alpha) in [(1024, 0.01), (2048, 0.02)] {
        let mut foreign = UddSketch::new(max_buckets, alpha).unwrap();
        foreign.update(1.0);
        assert!(merge(&foreign.serialize()).is_err(), "{foreign:?}");
    }
}
