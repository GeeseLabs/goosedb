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

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_io::IcebergTableSource;
use goose_ir::ScalarValue;

fn source<'a>(ctx: &'a SessionContext, name: &str) -> &'a IcebergTableSource {
    ctx.catalog()[name].as_any().downcast_ref().unwrap()
}

pub(super) fn explain(ctx: &mut SessionContext, query: &str) -> String {
    let SqlOutput::Explain(plan) = ctx.execute_etl_sql(query).unwrap() else {
        panic!("expected an explanation");
    };
    plan
}

pub fn create_readings(ctx: &mut SessionContext, location: &str) {
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE readings(id BIGINT NOT NULL ENCODING 'plain')
         USING iceberg LOCATION '{location}' WITH (row_group_rows=1024);
         INSERT INTO readings SELECT id FROM range(4096) r(id);
         INSERT INTO readings SELECT id+4096 FROM range(4096) r(id);
         INSERT INTO readings SELECT id+8192 FROM range(4096) r(id)"
    ))
    .unwrap();
}

pub fn check_pruning(ctx: &mut SessionContext, check_reads: impl FnOnce()) {
    let sql = "SELECT id FROM readings WHERE id = 5100";
    let plan = explain(ctx, &format!("EXPLAIN {sql}"));
    assert!(
        plan.lines()
            .any(|line| line.contains("MorselScanExec: readings")
                && line.contains("planned_pruned_files=2/3")),
        "{plan}"
    );
    assert!(!plan.contains("executed_pruned"), "{plan}");
    assert_eq!(plan, explain(ctx, &format!("EXPLAIN {sql}")));
    let all = explain(ctx, "EXPLAIN SELECT * FROM readings");
    assert!(all.contains("planned_pruned_files=0/3"), "{all}");
    check_reads();

    let analyzed = explain(ctx, &format!("EXPLAIN ANALYZE {sql}"));
    assert!(
        analyzed.contains(
            "planned_pruned_files=2/3   executed_pruned_files=2   executed_pruned_row_groups=3"
        ),
        "{analyzed}"
    );
    assert!(analyzed.contains("Output rows: 1"), "{analyzed}");

    let SqlOutput::Rows {
        batches, schema, ..
    } = ctx
        .execute_etl_sql("SELECT CAST(5100 AS BIGINT) AS k")
        .unwrap()
    else {
        panic!("expected join key");
    };
    ctx.register_memory("keys", schema, batches);
    let joined = explain(
        ctx,
        "EXPLAIN ANALYZE VERBOSE SELECT r.id FROM readings r JOIN keys d ON r.id = d.k WHERE r.id >= 4096",
    );
    assert!(joined.contains("runtime filters: id"), "{joined}");
    assert!(
        joined.contains(
            "planned_pruned_files=1/3   executed_pruned_files=2   executed_pruned_row_groups=3"
        ),
        "{joined}"
    );
    assert!(joined.contains("Output rows: 1"), "{joined}");
}

fn report(ctx: &mut SessionContext, sql: &str) -> Vec<ScalarValue> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected a receipt");
    };
    batches[0].get_row(0)
}

fn live_bytes(source: &IcebergTableSource) -> i64 {
    source
        .try_data_files()
        .unwrap()
        .iter()
        .map(|file| {
            let (len, _) = source
                .load_cached_parquet_metadata(&file.file_path)
                .unwrap();
            assert_eq!(len as i64, file.file_size_in_bytes);
            file.file_size_in_bytes
        })
        .sum()
}

/// The US partition needs its deletion vector materialized. The EU file stays live.
pub fn check_delete_compaction(ctx: &mut SessionContext, location: &str) {
    use ScalarValue::Int64;
    let table = source(ctx, "orders");
    let before = live_bytes(table);
    let original = table.try_data_files().unwrap().to_vec();
    assert_eq!(table.try_delete_file_count().unwrap(), 1);
    let dry = report(
        ctx,
        &format!("OPTIMIZE TABLE '{location}' WITH (DATA, DRY_RUN)"),
    );
    assert_eq!(
        dry[2..6],
        [Int64(3), Int64(3), Int64(before), Int64(before)]
    );
    let done = report(ctx, "OPTIMIZE TABLE orders WITH (DATA)");
    let table = source(ctx, "orders");
    let after = live_bytes(table);
    let unchanged = table
        .try_data_files()
        .unwrap()
        .iter()
        .filter(|file| original.iter().any(|old| old.file_path == file.file_path))
        .count();
    assert_eq!(unchanged, 1);
    assert_eq!(table.try_delete_file_count().unwrap(), 0);
    assert_eq!(
        done[2..6],
        [Int64(3), Int64(2), Int64(before), Int64(after)]
    );
    let noop = report(ctx, &format!("OPTIMIZE TABLE '{location}' WITH (DATA)"));
    assert_eq!(noop[2..6], [Int64(2), Int64(2), Int64(after), Int64(after)]);
    assert_eq!(
        report(
            ctx,
            "SELECT COUNT(*), COUNT(*) FILTER (WHERE id = 2) FROM orders"
        ),
        [Int64(4), Int64(0)]
    );
}

/// Keep the same rows and row groups and compare the stored column sizes across profiles.
pub fn check_codec(ctx: &mut SessionContext, location: &str) {
    use ScalarValue::Int64;
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE samples(n BIGINT NOT NULL ENCODING 'plain') USING iceberg LOCATION '{location}' WITH (row_group_rows=1024);
         INSERT INTO samples SELECT id % 8 FROM range(8192) r(id)"
    )).unwrap();
    let sizes = |ctx: &SessionContext, codec: &str, rewritten: bool| {
        let table = source(ctx, "samples");
        let files = table.try_data_files().unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(table.try_delete_file_count().unwrap(), 0);
        let (len, meta) = table
            .load_cached_parquet_metadata(&files[0].file_path)
            .unwrap();
        assert_eq!(meta.num_row_groups(), 8);
        let mut compressed = 0;
        let mut lineage_bytes = 0;
        for (index, group) in meta.row_groups().iter().enumerate() {
            assert_eq!(group.num_rows(), 1024);
            assert_eq!(group.num_columns(), if rewritten { 3 } else { 1 });
            let col = group.column(0);
            assert!(col.compression().to_string().starts_with(codec));
            assert!(col.dictionary_page_offset().is_none());
            assert_eq!(col.num_values(), 1024);
            compressed += col.compressed_size();
            if rewritten {
                let ids = group.column(1);
                let seq = group.column(2);
                assert_eq!(ids.column_descr().name(), "_row_id");
                assert_eq!(seq.column_descr().name(), "_last_updated_sequence_number");
                assert!(ids.dictionary_page_offset().is_none());
                assert!(
                    ids.encodings()
                        .any(|e| e.to_string() == "DELTA_BINARY_PACKED")
                );
                let first = index as i64 * 1024;
                let stats = ids.statistics().unwrap();
                assert_eq!(stats.min_bytes_opt().unwrap(), first.to_le_bytes());
                assert_eq!(stats.max_bytes_opt().unwrap(), (first + 1023).to_le_bytes());
                lineage_bytes += ids.compressed_size() + seq.compressed_size();
            }
        }
        (len as i64, compressed, lineage_bytes)
    };
    let initial = sizes(ctx, "ZSTD", false);
    let default = report(ctx, "OPTIMIZE TABLE samples WITH (DATA, FORCE)");
    let balanced = sizes(ctx, "ZSTD", true);
    assert_eq!(
        default[2..6],
        [Int64(1), Int64(1), Int64(initial.0), Int64(balanced.0)]
    );
    assert_eq!(initial.1, balanced.1);
    assert!(balanced.2 > 0 && balanced.0 >= initial.0 + balanced.2);
    let fast = report(
        ctx,
        &format!("OPTIMIZE TABLE '{location}' WITH (DATA, FORCE, PROFILE fast_query)"),
    );
    let snappy = sizes(ctx, "SNAPPY", true);
    assert_eq!(
        fast[2..6],
        [Int64(1), Int64(1), Int64(balanced.0), Int64(snappy.0)]
    );
    eprintln!(
        "Parquet (file bytes, compressed column bytes, lineage) {initial:?} {balanced:?} {snappy:?}"
    );
    assert!(snappy.1 > balanced.1 && snappy.0 > balanced.0);
}
