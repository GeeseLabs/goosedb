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

use goose_distributed::test_utils::ext::*;

use super::*;

#[test]
fn grouped_filter_uses_secondary_semijoin_key_only_through_safe_measures() {
    use PhysicalPlan as P;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    let ints = |names: &[&str]| {
        Schema::new(
            names
                .iter()
                .map(|name| Field::new(*name, DataType::Int64, false))
                .collect(),
        )
        .with_global_ids()
    };
    let raw = Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("m", DataType::Decimal(8, 2), false),
    ])
    .with_global_ids();
    let cols = [
        ScalarValue::Int64(1),
        ScalarValue::Int64(2),
        ScalarValue::Decimal128(3, 8, 2),
    ]
    .map(|v| Vector::new_constant(v, 128))
    .to_vec();
    let batch = RowVector::new(Arc::new(raw.clone()), cols).unwrap();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "fact".to_owned(),
        Arc::new(MemoryTableSource::new("fact", raw.clone(), vec![batch])) as Arc<dyn TableSource>,
    )]);
    let exchange = |input: P, key: Expr| P::Exchange {
        input: Box::new(input),
        partitioning: Partitioning::Hash(vec![key], 2),
    };
    let values = |schema: Schema| {
        let len = schema.len();
        Box::new(P::Values {
            schema,
            rows: vec![vec![ScalarValue::Int64(1); len]],
        })
    };
    let left_schema = ints(&["u", "v"]);
    let right_id_schema = ints(&["id"]);
    let mut left = exchange(
        P::HashJoin {
            build_side: Default::default(),
            left: values(left_schema.clone()),
            right: values(right_id_schema.clone()),
            join_type: goose_ir::JoinType::LeftSemi,
            on: vec![(
                col_ref(left_schema.field(1)),
                col_ref(right_id_schema.field(0)),
            )],
            null_equals_null: vec![],
            filter: None,
            schema: left_schema.clone(),
            output_projection: None,
        },
        col_ref(left_schema.field(1)),
    );
    let agg = goose_ir::sum(col_ref(raw.field(2)));
    let schema = Schema::new(vec![
        raw.field(0).clone(),
        raw.field(1).clone(),
        Field::new("total", agg.data_type(&raw).unwrap(), true).with_id(goose_ir::next_column_id()),
    ]);
    let group = |input: P, mode| P::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(input),
        group_exprs: vec![col_ref(raw.field(0)), col_ref(raw.field(1))],
        aggr_exprs: vec![agg.clone()],
        mode,
        schema: schema.clone(),
    };
    let partial = group(
        P::Scan {
            spec: TableScanSpec::new("fact", raw.clone()),
        },
        goose_exec::HashAggMode::Partial,
    );
    let final_group = group(
        exchange(partial, col_ref(raw.field(1))),
        goose_exec::HashAggMode::Final,
    );
    let projected = |precision| P::Project {
        input: Box::new(final_group.clone()),
        exprs: vec![
            col_ref(raw.field(0)),
            col_ref(raw.field(1)),
            Expr::BinaryExpr {
                left: Box::new(col_ref(schema.field(2))),
                op: BinaryOp::Mul,
                right: Box::new(lit(ScalarValue::Decimal128(2, 1, 0))),
                data_type: DataType::Decimal(precision, 2),
            },
        ],
        schema: Schema::new(vec![
            raw.field(0).clone(),
            raw.field(1).clone(),
            Field::new("doubled", DataType::Decimal(precision, 2), true)
                .with_id(goose_ir::next_column_id()),
        ]),
    };
    let keys = [
        (col_ref(left_schema.field(0)), col_ref(raw.field(0))),
        (col_ref(left_schema.field(1)), col_ref(raw.field(1))),
    ];
    let mut safe = projected(20);
    let target = probe_columns(&mut safe, 1, true, true, &catalog);
    assert_eq!(target.len(), 1);
    assert_eq!((&*target[0].0.table_name, target[0].1), ("fact", 1));
    assert!(probe_columns(&mut safe, 2, true, true, &catalog).is_empty());
    assert!(probe_columns(&mut projected(4), 1, true, true, &catalog).is_empty());
    let selected = grouped_target(&mut left, &mut safe, &keys, &[], &catalog).unwrap();
    assert_eq!((selected.keys[0].slot, selected.targets[0].column), (1, 1));
    assert!(selected.observed_limit.is_none());
    let PhysicalPlan::Exchange { input, .. } = &mut left else {
        unreachable!()
    };
    let PhysicalPlan::HashJoin { right, .. } = input.as_mut() else {
        unreachable!()
    };
    let mut spec = TableScanSpec::new("dim", right_id_schema.clone());
    spec.filters.push(binary(
        col_ref(right_id_schema.field(0)),
        BinaryOp::Gt,
        lit(ScalarValue::Int64(0)),
    ));
    **right = PhysicalPlan::Exchange {
        partitioning: Partitioning::Broadcast,
        input: Box::new(PhysicalPlan::Scan { spec }),
    };
    let observed = grouped_target(&mut left, &mut safe, &keys, &[], &catalog).unwrap();
    assert_eq!(observed.observed_limit, Some(16.));
    assert_eq!(observed.keys[0].slot, 1);
    assert!(grouped_target(&mut left, &mut safe, &keys, &[false, true], &catalog).is_none());
    assert!(grouped_target(&mut left, &mut projected(4), &keys, &[], &catalog).is_none());
}

#[test]
fn membership_follows_projected_build_keys_to_their_completed_source() {
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::Schema;
    use goose_ir::lit;
    let schema = |names: &[&str]| {
        Schema::new(
            names
                .iter()
                .map(|name| Field::new(*name, DataType::Int64, false))
                .collect(),
        )
        .with_global_ids()
    };
    let source = |id, s: Schema| {
        Box::new(PhysicalPlan::ExchangeSource {
            exchange_id: id,
            schema: s,
            estimated_base_rows: None,
            has_filter_or_reduction: false,
        })
    };
    let ls = schema(&["probe_join", "probe_key"]);
    let rs = schema(&["build_key", "build_join"]);
    let join_schema = Schema::new(vec![ls.field(1).clone(), rs.field(0).clone()]);
    let join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: source(10, ls.clone()),
        right: source(20, rs.clone()),
        join_type: JoinType::Inner,
        on: vec![(col_ref(ls.field(0)), col_ref(rs.field(1)))],
        null_equals_null: vec![],
        filter: None,
        output_projection: Some((vec![1], vec![0])),
        schema: join_schema.clone(),
    };
    let projected = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(join),
            predicate: lit(true),
        }),
        exprs: vec![
            col_ref(join_schema.field(1)),
            col_ref(join_schema.field(0)),
            lit(42i64),
        ],
        schema: schema(&["published", "probe_key", "computed"]),
    };
    assert_eq!(key_source_exchange(&projected, 0), Some(20));
    assert_eq!(key_source_exchange(&projected, 1), Some(10));
    assert_eq!(key_source_exchange(&projected, 2), None);
    let raw_schema = schema(&["raw"]);
    let grouped = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: source(30, raw_schema.clone()),
        group_exprs: vec![col_ref(raw_schema.field(0))],
        aggr_exprs: vec![goose_ir::count(col_ref(raw_schema.field(0)))],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: goose_exec::HashAggMode::Final,
        schema: schema(&["group", "count"]),
    };
    let ordered = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Distinct {
            input: Box::new(grouped),
            partial: false,
        }),
        exprs: vec![],
    };
    assert_eq!(key_source_exchange(&ordered, 0), Some(30));
    assert_eq!(key_source_exchange(&ordered, 1), None);
}

fn int_schema(names: &[&str]) -> goose_ir::Schema {
    goose_ir::Schema::new(
        names
            .iter()
            .map(|n| goose_ir::Field::new(*n, DataType::Int64, true))
            .collect(),
    )
}

/// A table that reports per-column distinct counts and key spreads, and no rows.
struct DistinctCounts {
    inner: goose_vector::MemoryTableSource,
    ndv: HashMap<&'static str, u64>,
    spread: HashMap<&'static str, f64>,
}

impl TableSource for DistinctCounts {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn schema(&self) -> &goose_ir::Schema {
        self.inner.schema()
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }
    fn distinct_estimate(&self, column: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        self.ndv
            .get(column)
            .copied()
            .map(|value| goose_ir::stats::Estimate::Point {
                value,
                source: goose_ir::stats::Provenance::Unspecified,
            })
    }
    fn estimated_key_spread(&self, column: &str, _: &[Expr]) -> Option<f64> {
        self.spread.get(column).copied()
    }
    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<
        (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
        goose_vector::IoError,
    > {
        self.inner.plan_morsels(req)
    }
    fn read_morsel(
        &self,
        morsel: &goose_vector::IoMorsel,
        size: usize,
    ) -> exn::Result<Vec<goose_vector::RowVector>, goose_vector::IoError> {
        self.inner.read_morsel(morsel, size)
    }
}

fn catalog_with(
    table: &str,
    schema: &goose_ir::Schema,
    ndv: &[(&'static str, u64)],
) -> HashMap<String, Arc<dyn TableSource>> {
    let source = DistinctCounts {
        inner: goose_vector::MemoryTableSource::new(table, schema.clone(), vec![]),
        ndv: ndv.iter().copied().collect(),
        spread: HashMap::new(),
    };
    HashMap::from([(table.to_owned(), Arc::new(source) as Arc<dyn TableSource>)])
}

/// A Bloom summary of `keys` in a ring of `words`, as a shared producer Bloom.
fn bloom_domain(words: usize, keys: impl Iterator<Item = i64>) -> ScanDomain {
    let mut range = KeyRange::default().with_words(vec![0; words], true);
    keys.for_each(|k| range.insert(k, None));
    let domain = ScanDomain::from(range);
    assert!(domain.set.as_ref().is_some_and(|set| set.is_bloom));
    domain
}

fn occupancy(set: &goose_ir::ScanKeySet) -> f64 {
    let ones: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
    ones as f64 / (set.words.len() * 64) as f64
}

#[test]
fn colliding_memberships_keep_the_sparser_observed_domain_in_both_orders() {
    let mut sparse = KeyRange::default().with_words(vec![0; 4], false);
    let mut dense = sparse.clone();
    for k in [0, 127] {
        sparse.insert(k, None);
    }
    for k in (0..128).step_by(3) {
        dense.insert(k, None);
    }
    let domains = [ScanDomain::from(sparse), ScanDomain::from(dense)];
    assert!(domains.iter().all(|d| d.set.is_some()));
    let schema = int_schema(&["a", "b"]);
    let none = HashMap::new();
    for order in [[0, 1], [1, 0]] {
        // Different columns keep one membership each.
        let mut spec = TableScanSpec::new("t", schema.clone());
        for i in order {
            domains[i].attach(&mut spec, i, &none);
        }
        let mut slots: Vec<_> = spec.key_sets.iter().map(|set| set.slot).collect();
        slots.sort_unstable();
        assert_eq!(slots, [0, 1]);
        assert!(spec.filters.iter().any(|f| f.to_string().contains("a")));
        assert!(spec.filters.iter().any(|f| f.to_string().contains("b")));
        // One column keeps the sparser membership.
        let mut spec = TableScanSpec::new("t", schema.clone());
        for i in order {
            domains[i].attach(&mut spec, 1, &none);
        }
        assert_eq!(spec.key_sets.len(), 1);
        assert_eq!(spec.key_sets[0].slot, 1);
        assert_eq!(
            spec.key_sets[0].words,
            domains[0].set.as_ref().unwrap().words
        );
    }
}

#[test]
fn a_selective_bloom_survives_an_unselective_one_on_another_key() {
    // A filtered dimension keeps 5% of a 2M-value part key, while its supplier
    // key covers 90% of a 10K-value domain in a sparser ring.
    let schema = int_schema(&["partkey", "suppkey"]);
    let catalog = catalog_with(
        "lineitem",
        &schema,
        &[("partkey", 2_000_000), ("suppkey", 10_000)],
    );
    let part = bloom_domain(1 << 14, (0..100_000).map(|i| i * 20 + 3));
    let supp = bloom_domain(1 << 12, (0..9_000).map(|i| i + 1));
    let (part_set, supp_set) = (part.set.as_ref().unwrap(), supp.set.as_ref().unwrap());
    // Raw occupancy alone would prefer the unselective supplier membership.
    assert!(occupancy(supp_set) < occupancy(part_set));
    let (part_rate, part_useful) = pass_rate(part_set, Some(2_000_000));
    let (supp_rate, supp_useful) = pass_rate(supp_set, Some(10_000));
    assert!(part_useful && part_rate < 0.06, "{part_rate}");
    assert!(!supp_useful && supp_rate > 0.85, "{supp_rate}");
    for first_part in [true, false] {
        let mut spec = TableScanSpec::new("lineitem", schema.clone());
        let order = if first_part {
            [(&part, 0), (&supp, 1)]
        } else {
            [(&supp, 1), (&part, 0)]
        };
        for (domain, slot) in order {
            domain.attach(&mut spec, slot, &catalog);
        }
        assert_eq!(spec.key_sets.len(), 1);
        assert_eq!(spec.key_sets[0].slot, 0);
        assert_eq!(spec.key_sets[0].words, part_set.words);
        // Both committed ranges still apply.
        assert!(
            spec.filters
                .iter()
                .any(|f| f.to_string().contains("partkey"))
        );
        assert!(
            spec.filters
                .iter()
                .any(|f| f.to_string().contains("suppkey"))
        );
    }
}

#[test]
fn selective_blooms_on_two_columns_both_filter_the_scan() {
    let schema = int_schema(&["a", "b"]);
    let catalog = catalog_with("t", &schema, &[("a", 1_000_000), ("b", 1_000_000)]);
    let a = bloom_domain(1 << 13, (0..20_000).map(|i| i * 50));
    let b = bloom_domain(1 << 13, (0..20_000).map(|i| i * 50 + 25));
    let mut spec = TableScanSpec::new("t", schema.clone());
    a.attach(&mut spec, 0, &catalog);
    b.attach(&mut spec, 1, &catalog);
    assert_eq!(spec.key_sets.len(), 2);
    let filters: Vec<_> = spec
        .key_sets
        .iter()
        .map(|set| {
            (
                set.slot,
                goose_vector::RuntimeFilter::from_exchange_keys(schema.field(set.slot), set),
            )
        })
        .collect();
    // Rows matching both keys, either key alone, or neither.
    let rows: [(i64, i64); 4] = [(500, 525), (500, 7), (11, 525), (13, 17)];
    let column = |pick: fn(&(i64, i64)) -> i64| {
        goose_vector::Vector::from_scalars(
            &DataType::Int64,
            &rows
                .iter()
                .map(|r| ScalarValue::Int64(pick(r)))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let columns = [column(|r| r.0), column(|r| r.1)];
    let mut selection = None;
    for (slot, rf) in &filters {
        selection = Some(rf.eval_on_vector(&columns[*slot], selection.as_ref()));
    }
    let selection = selection.unwrap();
    assert_eq!(selection.active_count(), 1);
    assert!(selection.iter_selected().eq([0]));
}

#[test]
fn scan_memberships_keep_the_most_selective_within_the_key_limit() {
    let names: Vec<String> = (0..=KeyRange::MAX_FILTER_KEYS)
        .map(|i| format!("c{i}"))
        .collect();
    let schema = int_schema(&names.iter().map(String::as_str).collect::<Vec<_>>());
    let none = HashMap::new();
    let mut spec = TableScanSpec::new("t", schema);
    // Column i keeps i + 1 of every 64 values; the last is the densest.
    for slot in 0..=KeyRange::MAX_FILTER_KEYS {
        let mut range = KeyRange::default().with_words(vec![0; 16], false);
        (0..1_024)
            .filter(|k| k % 64 <= slot as i64)
            .for_each(|k| range.insert(k, None));
        ScanDomain::from(range).attach(&mut spec, slot, &none);
    }
    let mut slots: Vec<_> = spec.key_sets.iter().map(|set| set.slot).collect();
    slots.sort_unstable();
    assert_eq!(slots, (0..KeyRange::MAX_FILTER_KEYS).collect::<Vec<_>>());
}

#[test]
fn committed_domains_merge_exact_windows_and_hash_wide_keys_within_budget() {
    let summarize = |keys: &[i64], admitted: bool| {
        let mut range = KeyRange::default();
        if admitted {
            range = range.with_words(vec![0; 1 << 12], false);
        }
        for &x in keys {
            range.insert(x, None);
        }
        range
    };
    let original = summarize(&[-65, -1, 0], true);
    let mut merged = original.clone();
    merged.merge(summarize(&[0, 64, 130], true), None);
    let set = merged.into_scan_set(1).unwrap();
    let decode = (set.base..=set.max)
        .filter(|&n| {
            let offset = (n - set.base) as usize;
            set.words[offset / 64] & (1 << (offset % 64)) != 0
        })
        .collect::<Vec<_>>();
    assert_eq!(decode, [-65, -1, 0, 64, 130]);
    let mut partial = original.clone();
    partial.merge(summarize(&[5], false), None);
    assert!(partial.into_scan_set(0).is_none());
    let mut denied = original.clone();
    denied.insert(i64::MAX, Some(&goose_exec::MemoryPool::new(1024)));
    assert!(denied.into_scan_set(0).is_none());
    let mut wide = original;
    wide.merge(summarize(&[i64::MIN, i64::MAX], true), None);
    let set = wide.into_scan_set(0).unwrap();
    let bits = goose_vector::BloomFilter::from_blocks(set.words);
    for key in [i64::MIN, -65, -1, 0, i64::MAX] {
        assert!(bits.might_contain_hash(goose_ir::hash::hash_u64(key as u64)));
    }
    assert!(!bits.might_contain_hash(goose_ir::hash::hash_u64(1)));
}

#[test]
fn all_slots_and_residual_bounds_extract_multi_key_and_cast_inequality() {
    use goose_ir::Field;
    use goose_ir::Schema;
    let shared_id = goose_ir::next_column_id();
    let left_schema = Schema::new(vec![
        Field::new("inv_item_sk", DataType::Int32, false).with_id(goose_ir::next_column_id()),
        Field::new("inv_date_sk", DataType::Int32, false).with_id(goose_ir::next_column_id()),
        Field::new("inv_qty", DataType::Int32, true).with_id(goose_ir::next_column_id()),
        Field::new("shared_col", DataType::Int32, false).with_id(shared_id),
    ]);
    let right_schema = Schema::new(vec![
        Field::new("cs_item_sk", DataType::Int32, false).with_id(goose_ir::next_column_id()),
        Field::new("d_date_sk", DataType::Int32, false).with_id(goose_ir::next_column_id()),
        Field::new("cs_qty", DataType::Int64, true).with_id(goose_ir::next_column_id()),
        Field::new("shared_col", DataType::Int32, false).with_id(shared_id),
    ]);
    let on = vec![
        (
            col_ref(left_schema.field(0)),
            col_ref(right_schema.field(0)),
        ),
        (
            col_ref(left_schema.field(1)),
            col_ref(right_schema.field(1)),
        ),
    ];
    let inv_qty = col_ref(left_schema.field(2));
    let cs_qty = col_ref(right_schema.field(2));
    let shared_col = col_ref(left_schema.field(3));
    let left = PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: left_schema,
    };
    let right = PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: right_schema,
    };
    assert_eq!(all_slots(&left, &right, &on, &[]), vec![(0, 0), (1, 1)]);

    // `CAST(inv_qty AS Int64) < cs_qty` and flipped `cs_qty >= CAST(inv_qty AS Int64)`
    let cast_inv = Expr::Cast {
        expr: Box::new(inv_qty),
        data_type: DataType::Int64,
    };
    let filter = binary(
        binary(cast_inv.clone(), BinaryOp::Lt, cs_qty.clone()),
        BinaryOp::And,
        binary(cs_qty.clone(), BinaryOp::GtEq, cast_inv.clone()),
    );
    assert_eq!(
        residual_bounds(&left, &right, &on, Some(&filter)),
        vec![(2, 2, BinaryOp::Lt), (2, 2, BinaryOp::LtEq)]
    );

    // Ambiguous ColumnId present on both sides is skipped.
    let ambiguous = binary(shared_col, BinaryOp::Lt, cs_qty.clone());
    assert!(residual_bounds(&left, &right, &on, Some(&ambiguous)).is_empty());

    // Cross-side shadowing by a non-whitelisted type (Int16 on left shadows Int32 on right)
    // must NOT misbind `x` to the right side.
    let shadow_x_id = goose_ir::next_column_id();
    let shadow_left_schema = Schema::new(vec![
        Field::new("a", DataType::Int32, false).with_id(goose_ir::next_column_id()),
        Field::new("x", DataType::Int16, false).with_id(shadow_x_id),
    ]);
    let shadow_right_schema = Schema::new(vec![
        Field::new("x", DataType::Int32, false).with_id(shadow_x_id),
        Field::new("k", DataType::Int32, false).with_id(goose_ir::next_column_id()),
    ]);
    let shadow_filter = binary(
        col_ref(shadow_left_schema.field(0)),
        BinaryOp::Lt,
        Expr::Cast {
            expr: Box::new(col_ref(shadow_right_schema.field(0))),
            data_type: DataType::Int32,
        },
    );
    let shadow_left = PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: shadow_left_schema,
    };
    let shadow_right = PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: shadow_right_schema,
    };
    assert!(residual_bounds(&shadow_left, &shadow_right, &[], Some(&shadow_filter)).is_empty());

    // Duplicate ColumnId on left shadowing a single right column must also be skipped.
    let dup_left_schema = Schema::new(vec![
        Field::new("a", DataType::Int32, false).with_id(goose_ir::next_column_id()),
        Field::new("x", DataType::Int32, false).with_id(shadow_x_id),
        Field::new("x", DataType::Int32, false).with_id(shadow_x_id),
    ]);
    let dup_filter = binary(
        col_ref(dup_left_schema.field(0)),
        BinaryOp::Lt,
        col_ref(dup_left_schema.field(1)),
    );
    let dup_left = PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: dup_left_schema,
    };
    assert!(residual_bounds(&dup_left, &shadow_right, &[], Some(&dup_filter)).is_empty());

    // Fallible residual filter (division) disables residual bound extraction.
    let fallible = binary(
        binary(cast_inv, BinaryOp::Lt, cs_qty.clone()),
        BinaryOp::And,
        binary(
            binary(lit(ScalarValue::Int64(10)), BinaryOp::Div, cs_qty),
            BinaryOp::Gt,
            lit(ScalarValue::Int64(0)),
        ),
    );
    assert!(residual_bounds(&left, &right, &on, Some(&fallible)).is_empty());
}

#[test]
fn range_bound_attachment_handles_empty_overflow_and_tautology() {
    use goose_ir::Field;
    use goose_ir::Schema;
    let schema = Schema::new(vec![
        Field::new("q32", DataType::Int32, true),
        Field::new("q64", DataType::Int64, true),
    ]);
    let none = HashMap::new();
    let domain_of = |vals: &[i64]| {
        let mut r = KeyRange::default();
        for &v in vals {
            r.insert(v, None);
        }
        ScanDomain::from(r)
    };

    // Empty / all-NULL build -> lit(false).
    let mut spec = TableScanSpec::new("inv", schema.clone());
    domain_of(&[]).attach_kind(&mut spec, 0, FilterKind::RangeBound(BinaryOp::Lt), &none);
    assert_eq!(spec.filters, vec![lit(false)]);

    // Int32 probe `< max(100i64)` -> `q32 <= 99i32`.
    let mut spec = TableScanSpec::new("inv", schema.clone());
    domain_of(&[10, 100]).attach_kind(&mut spec, 0, FilterKind::RangeBound(BinaryOp::Lt), &none);
    assert_eq!(
        spec.filters,
        vec![binary(
            col_ref(schema.field(0)),
            BinaryOp::LtEq,
            lit(ScalarValue::Int32(99))
        )]
    );

    // Int32 probe `< i32::MIN` -> impossible -> lit(false).
    let mut spec = TableScanSpec::new("inv", schema.clone());
    domain_of(&[i64::from(i32::MIN)]).attach_kind(
        &mut spec,
        0,
        FilterKind::RangeBound(BinaryOp::Lt),
        &none,
    );
    assert_eq!(spec.filters, vec![lit(false)]);

    // Int32 probe `< (i32::MAX as i64) + 1` -> tautology -> no filter added.
    let mut spec = TableScanSpec::new("inv", schema.clone());
    domain_of(&[i64::from(i32::MAX) + 1]).attach_kind(
        &mut spec,
        0,
        FilterKind::RangeBound(BinaryOp::Lt),
        &none,
    );
    assert!(spec.filters.is_empty());

    // Int64 probe `> i64::MAX` -> impossible -> lit(false) without overflow.
    let mut spec = TableScanSpec::new("inv", schema.clone());
    domain_of(&[i64::MAX]).attach_kind(&mut spec, 1, FilterKind::RangeBound(BinaryOp::Gt), &none);
    assert_eq!(spec.filters, vec![lit(false)]);

    // Int64 probe `>= i64::MIN` -> tautology -> no filter added.
    let mut spec = TableScanSpec::new("inv", schema.clone());
    domain_of(&[i64::MIN]).attach_kind(&mut spec, 1, FilterKind::RangeBound(BinaryOp::GtEq), &none);
    assert!(spec.filters.is_empty());
}

#[test]
fn typed_range_bound_cross_width_preserves_boundary_rows() {
    use goose_ir::Field;
    use goose_ir::Schema;

    let schema = Schema::new(vec![
        Field::new("i8_col", DataType::Int8, true),
        Field::new("u8_col", DataType::UInt8, true),
        Field::new("d3_col", DataType::Decimal(3, 2), true),
    ]);
    let none = HashMap::new();
    let typed_domain = |vals: &[ScalarValue]| {
        let mut r = KeyRange::with_words(vec![0u64; 4], true);
        for (i, v) in vals.iter().enumerate() {
            r.insert_typed_scalar(v.clone(), (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        }
        ScanDomain::from(r)
    };

    // Int8 < Int16(200) is a tautology: must NOT push `i8_col < 127` (which would drop 127).
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[ScalarValue::Int16(10), ScalarValue::Int16(200)]).attach_kind(
        &mut spec,
        0,
        FilterKind::RangeBound(BinaryOp::Lt),
        &none,
    );
    assert!(spec.filters.is_empty());

    // Int8 < Int16(127) -> `i8_col <= 126`.
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[ScalarValue::Int16(10), ScalarValue::Int16(127)]).attach_kind(
        &mut spec,
        0,
        FilterKind::RangeBound(BinaryOp::Lt),
        &none,
    );
    assert_eq!(
        spec.filters,
        vec![binary(
            col_ref(schema.field(0)),
            BinaryOp::LtEq,
            lit(ScalarValue::Int8(126))
        )]
    );

    // Int8 < Int16(-128) -> impossible -> lit(false).
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[ScalarValue::Int16(-200), ScalarValue::Int16(-128)]).attach_kind(
        &mut spec,
        0,
        FilterKind::RangeBound(BinaryOp::Lt),
        &none,
    );
    assert_eq!(spec.filters, vec![lit(false)]);

    // Int8 > Int16(-200) is a tautology: must NOT drop -128.
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[ScalarValue::Int16(-200), ScalarValue::Int16(10)]).attach_kind(
        &mut spec,
        0,
        FilterKind::RangeBound(BinaryOp::Gt),
        &none,
    );
    assert!(spec.filters.is_empty());

    // UInt8 < UInt16(300) is a tautology: must NOT drop 255.
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[ScalarValue::UInt16(5), ScalarValue::UInt16(300)]).attach_kind(
        &mut spec,
        1,
        FilterKind::RangeBound(BinaryOp::Lt),
        &none,
    );
    assert!(spec.filters.is_empty());

    // UInt8 < UInt16(0) -> impossible -> lit(false).
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[ScalarValue::UInt16(0)]).attach_kind(
        &mut spec,
        1,
        FilterKind::RangeBound(BinaryOp::Lt),
        &none,
    );
    assert_eq!(spec.filters, vec![lit(false)]);

    // Decimal(3,2) < Decimal(5,2)(10.00) is a tautology: must NOT drop 9.99.
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[
        ScalarValue::Decimal128(100, 5, 2),
        ScalarValue::Decimal128(1_000, 5, 2),
    ])
    .attach_kind(&mut spec, 2, FilterKind::RangeBound(BinaryOp::Lt), &none);
    assert!(spec.filters.is_empty());

    // Decimal(3,2) < Decimal(5,2)(9.99) -> lossless `d3_col < Decimal(9.99, 3, 2)`.
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[
        ScalarValue::Decimal128(100, 5, 2),
        ScalarValue::Decimal128(999, 5, 2),
    ])
    .attach_kind(&mut spec, 2, FilterKind::RangeBound(BinaryOp::Lt), &none);
    assert_eq!(
        spec.filters,
        vec![binary(
            col_ref(schema.field(2)),
            BinaryOp::Lt,
            lit(ScalarValue::Decimal128(999, 3, 2))
        )]
    );

    // Decimal(3,2) > Decimal(5,2)(-10.00) is a tautology: must NOT drop -9.99.
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[
        ScalarValue::Decimal128(-1_000, 5, 2),
        ScalarValue::Decimal128(100, 5, 2),
    ])
    .attach_kind(&mut spec, 2, FilterKind::RangeBound(BinaryOp::Gt), &none);
    assert!(spec.filters.is_empty());

    // Decimal(3,2) > Decimal(5,2)(9.99) -> impossible -> lit(false).
    let mut spec = TableScanSpec::new("t", schema.clone());
    typed_domain(&[ScalarValue::Decimal128(999, 5, 2)]).attach_kind(
        &mut spec,
        2,
        FilterKind::RangeBound(BinaryOp::Gt),
        &none,
    );
    assert_eq!(spec.filters, vec![lit(false)]);
}

#[test]
fn cap_extended_scan_blooms_enforces_entry_and_word_wire_limits() {
    use goose_distributed::dispatch::StageScanBloom;

    // 1. Entry count > 16 and duplicate `(table, col_slots)` deduplication.
    let mut blooms = Vec::new();
    // Duplicate key on (t0, [0]): dense vs sparse -> sparse must win.
    blooms.push(StageScanBloom {
        table_name: "t0".into(),
        col_slots: vec![0],
        utf8_bounds: None,
        is_empty: false,
        words: Arc::new(vec![u64::MAX; 4]),
    });
    blooms.push(StageScanBloom {
        table_name: "t0".into(),
        col_slots: vec![0],
        utf8_bounds: None,
        is_empty: false,
        words: Arc::new(vec![1, 0, 0, 0]),
    });
    // Empty bloom (highest selectivity, 0 words) must always survive capping.
    blooms.push(StageScanBloom {
        table_name: "t_empty".into(),
        col_slots: vec![0],
        utf8_bounds: None,
        is_empty: true,
        words: Arc::new(Vec::new()),
    });
    for i in 1..=20u32 {
        blooms.push(StageScanBloom {
            table_name: format!("t{i}"),
            col_slots: vec![0, 1],
            utf8_bounds: None,
            is_empty: false,
            words: Arc::new(vec![(1u64 << (i % 63)) | 1; 8]),
        });
    }
    cap_extended_scan_blooms(&mut blooms);
    assert!(blooms.len() <= 16);
    assert!(
        blooms
            .iter()
            .any(|b| b.table_name == "t_empty" && b.is_empty)
    );
    let t0 = blooms.iter().find(|b| b.table_name == "t0").unwrap();
    assert_eq!(t0.words.as_slice(), &[1, 0, 0, 0]);
}

#[test]
fn decimal_equality_requires_matching_precision_and_scale_at_the_scan() {
    use goose_ir::Field;
    use goose_ir::Schema;

    let mut range = KeyRange::with_words(vec![0; 4], true);
    range.insert_typed_scalar(ScalarValue::Decimal128(-101, 18, 2), 42);
    let domain = ScanDomain::from(range);
    for ty in [
        DataType::Decimal(18, 2),
        DataType::Decimal(18, 3),
        DataType::Decimal(19, 2),
    ] {
        let matches = ty == DataType::Decimal(18, 2);
        let mut spec = TableScanSpec::new("t", Schema::new(vec![Field::nullable("k", ty)]));
        assert_eq!(
            domain.attach(&mut spec, 0, &HashMap::new()).is_some(),
            matches
        );
        assert_eq!(spec.filters.len(), usize::from(matches));
    }
}

#[test]
fn a_target_needs_a_selective_key_count_or_a_clustered_key() {
    // One year of a five-year fact: 363 build keys against 1,827 distinct dates.
    const DATES: u64 = 1_827;
    let schema = int_schema(&["date_sk"]);
    let kept = |build_rows: f64, ndv: Option<u64>, spread: Option<f64>| {
        let source = DistinctCounts {
            inner: goose_vector::MemoryTableSource::new("fact", schema.clone(), vec![]),
            ndv: ndv.map(|n| ("date_sk", n)).into_iter().collect(),
            spread: spread.map(|s| ("date_sk", s)).into_iter().collect(),
        };
        let catalog: HashMap<String, Arc<dyn TableSource>> =
            HashMap::from([("fact".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
        let mut spec = TableScanSpec::new("fact", schema.clone());
        let mut targets = vec![(&mut spec, 0)];
        retain_selective_targets(&mut targets, build_rows, &catalog);
        targets.len() == 1
    };
    let one_day = 1.0 / DATES as f64;
    for (build_rows, ndv, spread, expected) in [
        // Clustered: at most a fifth of the units can hold a key.
        (363.0, Some(DATES), Some(one_day), true),
        (363.0, None, Some(one_day), true),
        // Unknown clustering keeps the distinct-count rule.
        (363.0, Some(DATES), None, false),
        (228.0, Some(DATES), None, true),
        (229.0, Some(DATES), None, false),
        // Scattered keys, or a clustered domain that is mostly selected.
        (363.0, Some(DATES), Some(1.0), false),
        (363.0, Some(DATES), Some(0.01), false),
        (1_000.0, Some(DATES), Some(one_day), false),
        // The bound itself is excluded, and an unusable spread proves nothing.
        (2.0, Some(8), Some(0.25), false),
        (363.0, Some(DATES), Some(f64::NAN), false),
        (363.0, Some(DATES), Some(0.0), false),
        (363.0, Some(DATES), Some(-0.01), false),
        (363.0, Some(DATES), Some(f64::NEG_INFINITY), false),
        (363.0, Some(DATES), Some(f64::INFINITY), false),
        (0.0, None, Some(1.0), false),
        (0.0, None, Some(1.5), false),
        (0.0, None, Some(one_day), true),
        (0.0, Some(DATES), Some(1.0), true),
        (-1.0, Some(DATES), Some(one_day), false),
        (f64::NAN, Some(DATES), Some(one_day), false),
        (f64::INFINITY, Some(DATES), Some(one_day), false),
        // A selective key count needs no clustering.
        (31.0, Some(DATES), Some(1.0), true),
    ] {
        assert_eq!(
            kept(build_rows, ndv, spread),
            expected,
            "{build_rows} keys, ndv {ndv:?}, spread {spread:?}"
        );
    }
    // A table missing from the catalog has no statistics at all.
    let mut spec = TableScanSpec::new("absent", schema.clone());
    let mut targets = vec![(&mut spec, 0)];
    retain_selective_targets(&mut targets, 1.0, &HashMap::new());
    assert!(targets.is_empty());
}
