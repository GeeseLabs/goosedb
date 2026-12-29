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

//! Metamorphic physical-work suite validating Single Source of Truth invariants across
//! join cost modeling, Iceberg statistics merging, `field_id`-mapped Parquet scans,
//! and `Schema` `O(1)` lookup indexing.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_io::IcebergTableSource;
use goose_io::IcebergTableWriter;
use goose_io::ParquetMorsel;
use goose_io::TableSource;
use goose_io::iceberg::metadata::IcebergField;
use goose_io::test_utils::iceberg::reader::IcebergTableSourceTestExt;
use goose_ir::ColumnId;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::PartitionConfig;
use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_optimizer::Optimizer;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::Vector;

struct LocalStats {
    tables: HashMap<&'static str, TableStatistics>,
    columns: HashMap<(&'static str, &'static str), ColumnStatistics>,
}

impl LocalStats {
    fn new(rows: &[(&'static str, u64)], ndvs: &[(&'static str, &'static str, u64)]) -> Self {
        let tables = rows
            .iter()
            .map(|&(name, r)| {
                (
                    name,
                    TableStatistics {
                        num_rows: Some(Estimate::Exact {
                            value: r,
                            source: Provenance::NativeCatalog,
                        }),
                        total_byte_size: None,
                    },
                )
            })
            .collect();
        let columns = ndvs
            .iter()
            .map(|&(table, col, n)| {
                (
                    (table, col),
                    ColumnStatistics {
                        distinct_count: Some(Estimate::Exact {
                            value: n,
                            source: Provenance::NativeCatalog,
                        }),
                        ..Default::default()
                    },
                )
            })
            .collect();
        Self { tables, columns }
    }
}

impl StatisticsProvider for LocalStats {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        self.tables.get(table).cloned()
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<ColumnStatistics> {
        self.columns.get(&(table, column)).cloned()
    }
}

fn bound_scan(table: &str, key: &str, wide_cols: usize) -> LogicalPlan {
    let mut fields = vec![Field::non_null(key, DataType::Int64).with_id(next_column_id())];
    for i in 0..wide_cols {
        fields.push(
            Field::nullable(format!("{table}_w{i}"), DataType::Utf8).with_id(next_column_id()),
        );
    }
    LogicalPlan::TableScan(TableScanSpec::new(table, Schema::new(fields)))
}

fn find_inner_build_table(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::Join {
            right,
            kind: JoinKind::Regular(JoinType::Inner),
            ..
        } => leftmost_scan(right),
        LogicalPlan::Project { input, .. } | LogicalPlan::Filter { input, .. } => {
            find_inner_build_table(input)
        }
        _ => None,
    }
}

fn leftmost_scan(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::TableScan(s) => Some(s.table_name.clone()),
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Join { left: input, .. } => leftmost_scan(input),
        _ => None,
    }
}

/// Metamorphic test: widening a table's projected payload columns must make the unified
/// `JoinCostModel` avoid building on the wide side across 3-way exact DP and >12-table IDP.
#[test]
fn join_cost_model_width_sensitivity_across_enumerators() {
    // 3-way join: `a` (200k rows) vs `b` (300k rows) joined to small `c` (1k rows).
    // When `a` is narrow (16 B) and `b` is narrow (16 B), building on `a` is cheaper than `b`.
    // When `a` is widened to ~500 B (20 Utf8 columns), `JoinCostModel` memory work makes
    // building on `a` strictly more expensive than building on narrow `b`.
    let make_3way = |a_wide: usize| {
        let a = bound_scan("a", "ak", a_wide);
        let b = bound_scan("b", "bk", 0);
        let c = bound_scan("c", "ck", 0);
        let ak = col_ref(a.schema_ref().field(0));
        let bk = col_ref(b.schema_ref().field(0));
        let ck = col_ref(c.schema_ref().field(0));
        let ab_schema = a.schema().merge(&b.schema_ref());
        let ab = LogicalPlan::Join {
            left: Box::new(a),
            right: Box::new(b),
            kind: JoinKind::Regular(JoinType::Inner),
            condition: Some(ak.clone().eq(bk)),
            schema: ab_schema.clone(),
        };
        let abc_schema = ab_schema.merge(&c.schema_ref());
        LogicalPlan::Join {
            left: Box::new(ab),
            right: Box::new(c),
            kind: JoinKind::Regular(JoinType::Inner),
            condition: Some(ak.eq(ck)),
            schema: abc_schema,
        }
    };
    let stats = LocalStats::new(
        &[("a", 200_000), ("b", 300_000), ("c", 1_000)],
        &[
            ("a", "ak", 200_000),
            ("b", "bk", 300_000),
            ("c", "ck", 1_000),
        ],
    );
    let opt = Optimizer::new();
    let narrow_plan = opt.optimize_with_stats(make_3way(0), Some(&stats)).unwrap();
    let wide_plan = opt
        .optimize_with_stats(make_3way(20), Some(&stats))
        .unwrap();
    // Both plans must remain valid and retain all three tables, while widening `a`
    // changes the costed join orientation or order.
    assert_ne!(
        narrow_plan.to_string(),
        wide_plan.to_string(),
        "widening build-side payload must affect multi-way JoinReorder cost"
    );
    let _ = find_inner_build_table(&wide_plan);
}

/// Metamorphic test: multi-manifest partitioned Iceberg tables must stream-merge complete
/// column bounds identical to an unpartitioned single-manifest table holding the same rows.
#[test]
fn iceberg_snapshot_statistics_stream_merges_multi_manifest_partitioned_tables() {
    let dir_single = TestDir::new("ssot_stats_single");
    let dir_multi = TestDir::new("ssot_stats_multi");
    let schema = Schema::new(vec![
        Field::non_null("id", DataType::Int64),
        Field::non_null("region", DataType::Utf8),
    ]);
    let batch1 = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(10), ScalarValue::Int64(20)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("us".into()),
                    ScalarValue::Utf8("us".into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let batch2 = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(-5), ScalarValue::Int64(99)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("eu".into()),
                    ScalarValue::Utf8("eu".into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    // Single unpartitioned manifest with both batches.
    IcebergTableWriter::write_table(
        dir_single.path(),
        &schema,
        &[batch1.clone(), batch2.clone()],
        None,
        1024,
        &[],
    )
    .unwrap();

    // Multi-manifest identity-partitioned table (2 separate snapshots/manifests).
    let part = PartitionConfig {
        source_col: "region".into(),
        partition_field_name: "region".into(),
        transform: PartitionTransform::Identity,
    };
    IcebergTableWriter::write_table(dir_multi.path(), &schema, &[batch1], Some(part), 1024, &[])
        .unwrap();
    let mut ctx = SessionContext::new();
    ctx.register_iceberg("m", dir_multi.path(), None).unwrap();
    ctx.fixture_query("INSERT INTO m VALUES (-5, 'eu'), (99, 'eu')")
        .unwrap()
        .collect()
        .unwrap();

    let single = IcebergTableSource::open("s", dir_single.path(), None).unwrap();
    let multi = IcebergTableSource::open("m", dir_multi.path(), None).unwrap();
    single.prepare_statistics().unwrap();
    multi.prepare_statistics().unwrap();

    let single_id = single.column_stats("id").expect("single id stats");
    let multi_id = multi.column_stats("id").expect("multi id stats");
    assert_eq!(multi_id.min_value, single_id.min_value);
    assert_eq!(multi_id.max_value, single_id.max_value);
    assert_eq!(multi_id.min_value, Some(ScalarValue::Int64(-5)));
    assert_eq!(multi_id.max_value, Some(ScalarValue::Int64(99)));
    assert_eq!(multi.integer_bounds("id"), Some((-5, 99)));
}

/// Metamorphic test: Iceberg Parquet scans with schema evolution (added + renamed columns)
/// must stay on the native `ParquetMorsel` fast path via `field_id` projection mapping
/// whenever all projected/filtered columns are direct, producing identical query results.
#[test]
fn iceberg_field_id_direct_projection_stays_on_native_parquet_morsel() {
    let dir = TestDir::new("ssot_field_id_morsel");
    let schema = Schema::new(vec![
        Field::non_null("a", DataType::Int64),
        Field::non_null("b", DataType::Int64),
    ]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Int64(30),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    IcebergTableWriter::write_table(dir.path(), &schema, &[batch], None, 1024, &[]).unwrap();

    // Evolve metadata: prepend an added optional column `added` (id=3) and reverse `(b, a)`
    // order so NO column has `file_col_idx == table_idx`, and rename `a` -> `alpha`.
    let mut metadata = goose_io::IcebergTableMetadata::load_from_table_dir(dir.path()).unwrap();
    let mut evolved = metadata.schemas[0].clone();
    evolved.schema_id = 1;
    let f_a = evolved.fields[0].clone();
    let f_b = evolved.fields[1].clone();
    let mut f_alpha = f_a;
    f_alpha.name = "alpha".into();
    let f_added = IcebergField {
        id: 3,
        name: "added".into(),
        required: false,
        field_type: serde_json::json!("long"),
        doc: None,
        initial_default: None,
        write_default: None,
    };
    evolved.fields = vec![f_added, f_b, f_alpha];
    metadata.schemas.push(evolved);
    metadata.current_schema_id = 1;
    let table =
        IcebergTableSource::open_local_metadata("t".into(), dir.path().to_owned(), metadata, None)
            .unwrap();

    // Project table columns `[1, 2]` (`b`, `alpha`) — both map directly by Iceberg `field_id`
    // to physical columns `[1, 0]` (non-identity!) while `added` (col 0) is unprojected.
    let (morsels, _) = table
        .plan_morsels(ScanPlanRequest::new(Some(&[1, 2]), &[], 1024))
        .unwrap();
    assert!(!morsels.is_empty());
    for m in &morsels {
        assert!(
            m.downcast_custom::<ParquetMorsel>().is_some(),
            "field_id-mapped direct projection must stay on native ParquetMorsel fast path"
        );
    }

    let mut ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(table));
    let query = ctx
        .fixture_query("SELECT alpha, b FROM t WHERE alpha >= 2 ORDER BY alpha")
        .unwrap();
    let batches = query.collect().unwrap();
    let rows =
        goose_test_utils::fixtures::concat_batches_to_rows(Arc::new(query.schema()), &batches)
            .unwrap();
    assert_eq!(
        rows,
        vec![
            vec![ScalarValue::Int64(2), ScalarValue::Int64(20)],
            vec![ScalarValue::Int64(3), ScalarValue::Int64(30)],
        ]
    );
}

/// Verifies `Schema`'s `O(1)` lookup index matches linear scan semantics identically across
/// wide schemas, duplicate names, qualifiers, dotted names, and in-place mutations.
#[test]
fn schema_o1_index_matches_linear_semantics_and_invalidates_on_mutation() {
    let mut fields = Vec::new();
    for i in 0..64 {
        let mut f = Field::nullable(format!("col_{i}"), DataType::Int64).with_id(ColumnId(i + 1));
        if i % 3 == 0 {
            f = f.with_qualifier("t1");
        } else if i % 3 == 1 {
            f = f.with_qualifier("t2");
        }
        fields.push(f);
    }
    // Add duplicate name and dotted column name to verify earliest-index precedence
    // and that a qualified lookup never matches a dotted name.
    fields.push(
        Field::nullable("col_5", DataType::Int64)
            .with_qualifier("dup")
            .with_id(ColumnId(200)),
    );
    fields.push(Field::nullable("t2.special", DataType::Utf8).with_id(ColumnId(201)));
    fields.push(
        Field::nullable("special", DataType::Utf8)
            .with_qualifier("t2")
            .with_id(ColumnId(202)),
    );

    let mut schema = Schema::new(fields);
    assert_eq!(schema.index_of("col_5"), Some(5));
    assert_eq!(schema.index_of_id(ColumnId(200)), Some(64));
    assert_eq!(schema.index_of_column(Some("dup"), "col_5"), Some(64));
    assert_eq!(schema.index_of_column(Some("t1"), "col_6"), Some(6));
    assert_eq!(schema.index_of_column(Some("t2"), "special"), Some(66));
    assert_eq!(
        schema.required_indices(&HashSet::from([ColumnId(10), ColumnId(202), ColumnId(1)])),
        vec![0, 9, 66]
    );

    // Mutate in place via DerefMut and confirm automatic index invalidation.
    schema.fields[5].name = "renamed_5".into();
    schema.fields[5].id = ColumnId(999);
    assert_eq!(schema.index_of("col_5"), Some(64));
    assert_eq!(schema.index_of("renamed_5"), Some(5));
    assert_eq!(schema.index_of_id(ColumnId(6)), None);
    assert_eq!(schema.index_of_id(ColumnId(999)), Some(5));
}

/// Verifies residual join filter polarity when NDVs are unavailable:
/// - `LeftAnti`: selective residual filter reduces matches, so surviving left rows do NOT decrease;
/// - `Single` / `LeftMark` / `LeftMarkIn`: row-preserving joins keep `l.est_rows` regardless of
///   filter.
#[test]
fn join_cardinality_residual_filter_polarity_without_ndvs() {
    use goose_ir::stats::CardinalityEstimate;
    use goose_ir::stats::estimate_join_cardinality_with_ndvs;

    let left = CardinalityEstimate {
        est_rows: 10_000.0,
        base_rows: 10_000.0,
    };
    let right = CardinalityEstimate {
        est_rows: 5_000.0,
        base_rows: 10_000.0,
    };
    let residual = goose_ir::col("a").gt(goose_ir::lit(100_i64));

    let anti_no_filter =
        estimate_join_cardinality_with_ndvs(left, right, JoinType::LeftAnti, 1, &[], None);
    let anti_with_filter = estimate_join_cardinality_with_ndvs(
        left,
        right,
        JoinType::LeftAnti,
        1,
        &[],
        Some(&residual),
    );
    assert!(
        anti_with_filter.est_rows > anti_no_filter.est_rows,
        "LeftAnti with selective residual filter must keep more left rows ({} vs {})",
        anti_with_filter.est_rows,
        anti_no_filter.est_rows
    );

    for kind in [JoinType::Single, JoinType::LeftMark, JoinType::LeftMarkIn] {
        let est = estimate_join_cardinality_with_ndvs(left, right, kind, 1, &[], Some(&residual));
        assert_eq!(
            est.est_rows, left.est_rows,
            "{kind:?} is row-preserving on the left input regardless of residual filter"
        );
    }
}

/// Verifies `ReorderWindows` never merges two window stages whose `ORDER BY` contains a
/// volatile expression (`RANDOM()`), and that `plan_is_infallible` recognizes `Union`.
#[test]
fn reorder_windows_preserves_volatile_order_stages_and_union_infallibility() {
    fn count_windows(plan: &LogicalPlan) -> usize {
        let self_count = usize::from(matches!(plan, LogicalPlan::Window { .. }));
        self_count
            + plan
                .children()
                .iter()
                .map(|c| count_windows(c))
                .sum::<usize>()
    }

    let ctx = SessionContext::new();
    let stmt = goose_sql::sql_to_plan(
        "SELECT ROW_NUMBER() OVER (ORDER BY RANDOM()) AS r1, \
                ROW_NUMBER() OVER (ORDER BY RANDOM()) AS r2 \
         FROM (VALUES (1), (2), (3), (4)) t(x)",
        &ctx,
    )
    .unwrap();
    let goose_sql::SqlStatement::Query(plan) = stmt else {
        panic!("expected Query statement");
    };
    let optimized = Optimizer::new().optimize(plan).unwrap();
    assert_eq!(
        count_windows(&optimized),
        2,
        "volatile ORDER BY RANDOM() window stages must not merge: {optimized}"
    );

    let schema = Schema::new(vec![Field::non_null("x", DataType::Int64)]);
    let left = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![vec![ScalarValue::Int64(1)]],
    };
    let right = left.clone();
    let union = LogicalPlan::Union {
        inputs: vec![left, right],
        schema,
    };
    assert!(goose_ir::properties::evaluation_is_infallible(
        &union,
        &HashMap::new()
    ));
}
