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

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

pub fn make_batch(schema: &Schema, cols: Vec<Vec<ScalarValue>>) -> RowVector {
    assert_eq!(cols.len(), schema.fields().len());
    let n = cols.first().map_or(0, Vec::len);
    let vecs: Vec<Vector> = schema
        .fields()
        .iter()
        .zip(cols)
        .map(|(f, vals)| Vector::from_scalars(&f.data_type, &vals).unwrap())
        .collect();
    RowVector::new_with_rows(Arc::new(schema.clone()), vecs, n).unwrap()
}
