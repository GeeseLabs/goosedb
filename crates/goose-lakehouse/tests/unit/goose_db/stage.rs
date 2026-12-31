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

//! Stage descriptors name stripes of a file whose footer the worker reads itself.

use goose_ir::ErrorCode;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::TableSource;

use super::*;

/// One-row stripes whose key is the stripe position and whose `parity` alternates.
fn write_stripes(path: &Path, stripes: i64) -> GooseTableSource {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("parity", DataType::Int64, false),
    ]);
    let batches: Vec<_> = (0..stripes)
        .map(|i| {
            batch(
                &schema,
                &[vec![ScalarValue::Int64(i)], vec![ScalarValue::Int64(i % 2)]],
            )
        })
        .collect();
    write_multi_stripe(path, &schema, &batches, GooseWriteOptions::default());
    inspect(path).open_table("t")
}

fn decode(source: &GooseTableSource, filters: &[Expr]) -> Arc<dyn TableSource> {
    let payload = source.encode_stage_source(filters).unwrap().unwrap();
    goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "t",
        source.schema(),
        &payload,
        vec![],
    )
    .unwrap()
}

/// Keys of every row the source exposes, without a scan filter.
fn exposed_ids(source: &dyn TableSource) -> Vec<i64> {
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 4_096))
        .unwrap();
    morsels
        .iter()
        .flat_map(|morsel| source.read_morsel(morsel, 4_096).unwrap())
        .flat_map(|batch| {
            (0..batch.num_rows).map(move |row| match batch.column(0).get_scalar(row) {
                ScalarValue::Int64(id) => id,
                other => panic!("unexpected key {other:?}"),
            })
        })
        .collect()
}

#[test]
fn a_worker_exposes_the_stripes_the_coordinator_kept() {
    let dir = tempfile::tempdir().unwrap();
    let source = write_stripes(&dir.path().join("t.goose"), 1_000);

    let all = decode(&source, &[]);
    assert_eq!(exposed_ids(&*all), (0..1_000).collect::<Vec<_>>());
    assert_eq!(all.estimated_row_count(), source.estimated_row_count());

    // Few ranges are kept exactly, and totals describe only those stripes.
    let filter = [Expr::InList {
        expr: Box::new(col("id")),
        list: vec![lit(3_i64), lit(4_i64), lit(900_i64)],
        negated: false,
    }];
    let few = decode(&source, &filter);
    assert_eq!(exposed_ids(&*few), [3, 4, 900]);
    assert_eq!(few.row_count_upper_bound(), Some(3));
    assert_eq!(few.integer_bounds("id"), Some((3, 900)));
    let (_, stats) = few
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filter, 4_096))
        .unwrap();
    assert_eq!((stats.total_files, stats.pruned_files), (1_000, 997));

    // Past the range limit neighbors join, which may add stripes but never drops one.
    let odd = [col("parity").eq(lit(1_i64))];
    let many = decode(&source, &odd);
    let exposed = exposed_ids(&*many);
    assert!(
        (0..1_000)
            .filter(|id| id % 2 == 1)
            .all(|id| exposed.contains(&id))
    );
    let (morsels, stats) = many
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &odd, 4_096))
        .unwrap();
    assert_eq!(morsels.len(), 500);
    assert_eq!((stats.total_files, stats.pruned_files), (1_000, 500));

    // A stage may lose every stripe before it is sent.
    let none = decode(&source, &[col("id").lt(lit(0_i64))]);
    let (morsels, stats) = none
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4_096))
        .unwrap();
    assert!(morsels.is_empty());
    assert_eq!((stats.total_files, stats.pruned_files), (1_000, 1_000));
    assert_eq!(none.row_count_upper_bound(), Some(0));
}

#[test]
fn a_worker_rejects_a_file_replaced_after_planning() {
    let dir = tempfile::tempdir().unwrap();
    for (name, replacement) in [("same.goose", [7, 8]), ("longer.goose", [7, 1 << 40])] {
        let path = dir.path().join(name);
        let planned = ints(&[1, 2]);
        write_single(&path, &planned.schema, std::slice::from_ref(&planned));
        let source = inspect(&path).open_table("t");
        let payload = source.encode_stage_source(&[]).unwrap().unwrap();
        // Warm the pinned footer before replacing the contents in place.
        assert_eq!(exposed_ids(&*decode(&source, &[])), [1, 2]);
        let replaced = ints(&replacement);
        let staged = dir.path().join("staged.goose");
        write_single(&staged, &replaced.schema, std::slice::from_ref(&replaced));
        let bytes = std::fs::read(staged).unwrap();
        if name == "same.goose" {
            assert_eq!(bytes.len() as u64, path.metadata().unwrap().len());
        }
        std::fs::write(&path, bytes).unwrap();
        let error = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
            "t",
            source.schema(),
            &payload,
            vec![],
        )
        .err()
        .unwrap();
        assert_eq!(error.code, ErrorCode::CasConflict, "{name}: {error:?}");
    }
}
