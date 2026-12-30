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

//! Single-threaded function benchmarks over prebuilt columns.

mod dictionary;
mod functions;
mod patterns;

use std::fmt;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::hint::black_box;

use divan::Bencher;
use divan::counter::ItemsCount;
use goose_function::FuncRegistry;
use goose_ir::DataType;
use goose_ir::GlobalContext;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

const ROWS: usize = 4096;

fn column(mut value: impl FnMut(usize) -> String) -> Vector {
    let mut builder = StringViewBuilder::with_capacity(ROWS);
    for row in 0..ROWS {
        builder.append_str(&value(row));
    }
    Vector::Flat(builder.finish())
}

fn literal(text: &str) -> Vector {
    Vector::new_constant(ScalarValue::Utf8(text.into()), ROWS)
}

struct Case {
    name: String,
    func: ScalarFunc,
    args: Vec<Vector>,
    output: DataType,
}

impl fmt::Display for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}

#[derive(Default)]
struct Cases(Vec<Case>);

impl Cases {
    fn add(
        &mut self,
        name: impl Into<String>,
        func: ScalarFunc,
        args: &[&Vector],
        output: DataType,
    ) {
        self.0.push(Case {
            name: name.into(),
            func,
            args: args.iter().copied().cloned().collect(),
            output,
        });
    }

    fn string(&mut self, name: &str, func: ScalarFunc, args: &[&Vector]) {
        self.add(name, func, args, DataType::Utf8);
    }

    fn variant(&mut self, name: &str, func: ScalarFunc, args: &[&Vector]) {
        self.add(name, func, args, DataType::Variant);
    }
}

impl Case {
    fn check(&self, args: &[&Vector]) -> Vector {
        let result = FuncRegistry::get()
            .eval_scalar(self.func, args, None, &self.output, ROWS)
            .unwrap();
        assert_eq!(result.data_type(), self.output, "{self}");
        assert_eq!(result.len(), ROWS, "{self}");
        result
    }

    fn measure(&self, bencher: Bencher) {
        let registry = FuncRegistry::get();
        let args: Vec<_> = self.args.iter().collect();
        self.check(&args);
        bencher.counter(ItemsCount::new(ROWS)).bench_local(|| {
            let result = registry
                .eval_scalar(self.func, black_box(&args), None, &self.output, ROWS)
                .unwrap();
            // Include dropping the output in the cost of each batch.
            black_box(result);
        });
    }
}

#[divan::bench(args = functions::cases())]
fn functions(bencher: Bencher, case: &Case) {
    case.measure(bencher);
}

#[divan::bench(args = patterns::cases())]
fn patterns(bencher: Bencher, case: &Case) {
    case.measure(bencher);
}

#[divan::bench(args = dictionary::cases())]
fn dictionary(bencher: Bencher, case: &Case) {
    case.measure(bencher);
}

fn main() {
    if GlobalContext::builder_from_host()
        .build()
        .env_var("GOOSE_BENCH_CHECKSUM")
        .as_deref()
        == Some("1")
    {
        for (group, cases) in [
            ("functions", functions::cases()),
            ("patterns", patterns::cases()),
            ("dictionary", dictionary::cases()),
        ] {
            for case in cases {
                let args: Vec<_> = case.args.iter().collect();
                let result = case.check(&args);
                let mut checksum = DefaultHasher::new();
                for row in 0..ROWS {
                    result.get_scalar(row).hash(&mut checksum);
                }
                println!("{group}::{case} {:016x}", checksum.finish());
            }
        }
    } else {
        divan::main();
    }
}
