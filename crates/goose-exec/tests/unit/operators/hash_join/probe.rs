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
use std::sync::atomic::Ordering;

use goose_exec::OperatorMetrics;
use goose_exec::test_utils::operators::hash_join::HashJoinTable;
use goose_exec::test_utils::operators::hash_join::JoinProbeScratch;
use goose_exec::test_utils::operators::hash_join::ProbeSpec;
use goose_exec::test_utils::operators::hash_join::probe::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn prefetched_packed_u64_matches_serial_for_all_join_types_nulls_and_selection() {
    let build_rows = 100_000usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int32, true),
        Field::new("k2", DataType::Int32, true),
    ]));
    // Include duplicate keys (rows 0,1,2 share (10,20); rows 3,4 share (30,40)) and
    // 100K unique rows so the salted directory exceeds `SALTED_BLOCK_MIN_BUCKETS`.
    let mut bk1 = Vec::with_capacity(build_rows);
    let mut bk2 = Vec::with_capacity(build_rows);
    for i in 0..build_rows as i32 {
        match i {
            0..=2 => {
                bk1.push(10);
                bk2.push(20);
            }
            3..=4 => {
                bk1.push(30);
                bk2.push(40);
            }
            _ => {
                bk1.push(i + 100);
                bk2.push((i % 997) + 100);
            }
        }
    }
    let build_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from(bk1),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from(bk2),
                nulls: None,
            }),
        ],
    )
    .unwrap();

    // Probe batch: mix of multi-match, single-match, miss, and NULL rows.
    let probe_n = 128usize;
    let mut pk1 = Vec::with_capacity(probe_n);
    let mut pk2 = Vec::with_capacity(probe_n);
    let mut pvalid = MutableBitmap::new_all_set(probe_n);
    for r in 0..probe_n as i32 {
        match r % 5 {
            0 => {
                pk1.push(10);
                pk2.push(20);
            }
            1 => {
                pk1.push(30);
                pk2.push(40);
            }
            2 => {
                pk1.push(r + 500);
                pk2.push(((r + 400) % 997) + 100);
            }
            3 => {
                pk1.push(999_999);
                pk2.push(999_999);
            }
            _ => {
                pk1.push(10);
                pk2.push(20);
                pvalid.unset(r as usize);
            }
        }
    }
    let base_probe = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from(pk1),
                nulls: Some(pvalid.freeze()),
            }),
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from(pk2),
                nulls: None,
            }),
        ],
    )
    .unwrap();

    let mut sparse = MutableBitmap::new_all_unset(probe_n);
    for r in (0..probe_n).step_by(3) {
        sparse.set(r);
    }
    let sparse_probe = base_probe
        .clone()
        .with_selection(SelectivityVector::from_bitmap(sparse.freeze()));

    let join_keys = vec![col("k1"), col("k2")];
    let out_schema_both = Arc::new(Schema::new(vec![
        Field::new("lk1", DataType::Int32, true),
        Field::new("lk2", DataType::Int32, true),
        Field::new("rk1", DataType::Int32, true),
        Field::new("rk2", DataType::Int32, true),
    ]));

    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        let out_schema = if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            Arc::clone(&schema)
        } else {
            Arc::clone(&out_schema_both)
        };
        for (use_sel, probe_batch) in [(false, &base_probe), (true, &sparse_probe)] {
            let table_pref = HashJoinTable::build(
                vec![build_batch.clone()],
                Arc::clone(&schema),
                &join_keys,
                join_type,
                None,
                OperatorMetrics::new_arc(),
            )
            .unwrap();
            let table_ser = HashJoinTable::build(
                vec![build_batch.clone()],
                Arc::clone(&schema),
                &join_keys,
                join_type,
                None,
                OperatorMetrics::new_arc(),
            )
            .unwrap();
            let index_pref = table_pref.index.as_ref().unwrap();
            assert!(index_pref.salted_directory().len() >= SALTED_BLOCK_MIN_BUCKETS);

            let flat = vec![
                probe_batch.column(0).to_flat(),
                probe_batch.column(1).to_flat(),
            ];
            let mut h_buf = Vec::new();
            let mut w_buf = Vec::new();
            let probe_view =
                index_pref.probe(&flat, probe_batch.num_rows, (&mut h_buf, &mut w_buf));
            struct SerialProbe<'a>(
                &'a goose_exec::test_utils::operators::hash_join::lookup::Probe<'a>,
            );
            impl MatchRows for SerialProbe<'_> {
                fn visit(&self, row: usize, next: impl FnMut(u32) -> bool) {
                    self.0.visit(row, next);
                }
            }

            // Use chunk_limit = 13 (< BLOCK=64) to exercise mid-block flushes.
            let spec = ProbeSpec {
                probe_keys: &join_keys,
                output_schema: &out_schema,
                output_projection: None,
                batch_size: 13,
                residual_filter: None,
            };
            let pref_batches = table_pref
                .probe_chunks(probe_batch, &join_keys, None, &out_schema, None, 13)
                .unwrap();
            let mut ser_batches = Vec::new();
            let mut es = ProbeEmitter::new(&table_ser, probe_batch, &spec, |b| {
                ser_batches.push(b);
                Ok(())
            });
            let (mut p2, mut b2) = (Vec::new(), Vec::new());
            let id2 = es
                .probe_matches(&SerialProbe(&probe_view), &mut p2, &mut b2)
                .unwrap();
            let full2 = id2 && p2.len() == probe_batch.num_rows;
            es.flush(&mut p2, &mut b2, full2).unwrap();

            let collect_rows = |batches: &[RowVector]| -> Vec<Vec<ScalarValue>> {
                let mut rows = Vec::new();
                for b in batches {
                    let c = b.compact();
                    for r in 0..c.num_rows {
                        rows.push(
                            (0..c.columns.len())
                                .map(|ci| c.column(ci).get_scalar(r))
                                .collect(),
                        );
                    }
                }
                rows
            };
            assert_eq!(
                collect_rows(&pref_batches),
                collect_rows(&ser_batches),
                "join_type={join_type:?} use_sel={use_sel}"
            );
            if matches!(join_type, JoinType::Right | JoinType::Full) {
                let m1: Vec<bool> = table_pref
                    .matched_build
                    .iter()
                    .map(|f| f.load(Ordering::Relaxed))
                    .collect();
                let m2: Vec<bool> = table_ser
                    .matched_build
                    .iter()
                    .map(|f| f.load(Ordering::Relaxed))
                    .collect();
                assert_eq!(m1, m2, "matched_build mismatch for {join_type:?}");
            }
        }
    }
}

#[test]
fn mark_matching_rows_prefetch_matches_generic() {
    let build_rows = 100_000usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int32, true),
        Field::new("k2", DataType::Int32, true),
    ]));
    let mut bk1 = Vec::with_capacity(build_rows);
    let mut bk2 = Vec::with_capacity(build_rows);
    for i in 0..build_rows as i32 {
        bk1.push(if i < 3 { 10 } else { i * 2 });
        bk2.push(if i < 3 { 20 } else { i * 2 + 1 });
    }
    let build_batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&bk1),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&bk2),
                nulls: None,
            }),
        ],
        build_rows,
    )
    .unwrap();
    let table = HashJoinTable::build(
        vec![build_batch],
        Arc::clone(&schema),
        &[col("k1"), col("k2")],
        JoinType::Left,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let index = table.index.as_ref().unwrap();
    assert!(index.salted_directory().len() >= SALTED_BLOCK_MIN_BUCKETS);

    let n = 256usize;
    let mut pk1 = Vec::with_capacity(n);
    let mut pk2 = Vec::with_capacity(n);
    let mut pnulls = MutableBitmap::with_capacity(n);
    for i in 0..n as i32 {
        match i % 5 {
            0 => {
                pk1.push(10);
                pk2.push(20);
                pnulls.push(true);
            }
            1 => {
                pk1.push(i * 2);
                pk2.push(i * 2 + 1);
                pnulls.push(true);
            }
            2 => {
                pk1.push(999_999);
                pk2.push(999_999);
                pnulls.push(true);
            }
            3 => {
                pk1.push(10);
                pk2.push(20);
                pnulls.push(false);
            }
            _ => {
                pk1.push((i + 500) * 2);
                pk2.push((i + 500) * 2 + 1);
                pnulls.push(true);
            }
        }
    }
    let flat = vec![
        FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&pk1),
            nulls: Some(pnulls.freeze()),
        },
        FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&pk2),
            nulls: None,
        },
    ];

    for use_sel in [false, true] {
        let sel = use_sel.then(|| {
            let mut bm = MutableBitmap::with_capacity(n);
            for i in 0..n {
                bm.push(i % 3 != 0);
            }
            SelectivityVector::from_bitmap(bm.freeze())
        });
        let mut keep_actual = vec![false; n];
        keep_actual[7] = true;
        let mut scratch = JoinProbeScratch::default();
        table.mark_matching_rows(&flat, n, sel.as_ref(), &mut keep_actual, &mut scratch);

        let mut keep_ref = vec![false; n];
        keep_ref[7] = true;
        let probe = index.probe(
            &flat,
            n,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );
        if let Some(s) = &sel {
            for r in s.iter_selected() {
                if !keep_ref[r] && probe.contains(r) {
                    keep_ref[r] = true;
                }
            }
        } else {
            for (r, k) in keep_ref.iter_mut().enumerate() {
                if !*k && probe.contains(r) {
                    *k = true;
                }
            }
        }
        assert_eq!(keep_actual, keep_ref, "mismatch with use_sel={use_sel}");
    }
}
