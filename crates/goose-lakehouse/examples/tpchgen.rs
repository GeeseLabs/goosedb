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

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::fs::File;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchReader;
use arrow_array::StringViewArray;
use clap::Parser;
use clap::ValueEnum;
use goose_io::EncoderProfile;
use goose_io::arrow_ipc::record_batch_to_row_vector;
use goose_io::arrow_ipc::schema_from_arrow;
use goose_lakehouse::GooseFileWriter;
use goose_lakehouse::GooseSortKey;
use goose_lakehouse::GooseWriteOptions;
use num_integer::Integer;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::basic::ZstdLevel;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use rand::RngExt;
use rand_pcg::Pcg32;
use serde_json::json;
use tpchgen::generators::*;
use tpchgen_arrow::*;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const DEFAULT_PARQUET_ROW_GROUP_ROWS: usize = 122_880;
const PARQUET_DICT_PAGE_BYTES: usize = 2 * 1024 * 1024;
const PARQUET_MIN_DATA_PAGE_BYTES: usize = 128 * 1024;
const PARQUET_MAX_DATA_PAGE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
enum OutputFormat {
    #[default]
    Parquet,
    Goose,
    Both,
}

impl OutputFormat {
    fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Goose => "goose",
            Self::Both => "both",
        }
    }

    fn writes_parquet(self) -> bool {
        matches!(self, Self::Parquet | Self::Both)
    }

    fn writes_goose(self) -> bool {
        matches!(self, Self::Goose | Self::Both)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
enum ProfileArg {
    #[default]
    Balanced,
    FastQuery,
    CompactArchive,
}

impl ProfileArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::FastQuery => "fast-query",
            Self::CompactArchive => "compact-archive",
        }
    }

    fn to_encoder_profile(self) -> EncoderProfile {
        match self {
            Self::Balanced => EncoderProfile::Balanced,
            Self::FastQuery => EncoderProfile::FastQuery,
            Self::CompactArchive => EncoderProfile::CompactArchive,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
enum GooseLayout {
    #[default]
    PerTable,
}

impl GooseLayout {
    fn as_str(self) -> &'static str {
        match self {
            Self::PerTable => "per-table",
        }
    }
}

#[derive(Parser)]
#[command(about = "Generate eight TPC-H tables as tuned Parquet and/or .goose v3 files")]
struct Args {
    /// New output directory for this dataset or shard.
    #[arg(long)]
    out: PathBuf,
    /// Data scale factor.
    #[arg(long, default_value_t = 1.0)]
    sf: f64,
    /// Output format(s) to emit from the same single-pass stream.
    #[arg(long, value_enum, default_value_t = OutputFormat::Parquet)]
    format: OutputFormat,
    /// Exponent of the finite Zipf law for orders per customer. Zero keeps the base data.
    #[arg(long, default_value_t = 0.0)]
    zipf: f64,
    /// Seed for customer popularity and order assignment in skewed data.
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Assign the most popular fifth of customers to the BUILDING market segment.
    #[arg(long)]
    correlate: bool,
    /// One-based shard number.
    #[arg(long, default_value_t = 1)]
    part: i32,
    /// Total number of shards.
    #[arg(long, default_value_t = 1)]
    parts: i32,
    /// Optimization profile for Parquet output (always writes PageIndex).
    #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
    parquet_profile: ProfileArg,
    /// Optional Parquet compression override (zstd, zstd1, zstd3, snappy, lz4, uncompressed).
    #[arg(long)]
    parquet_compression: Option<String>,
    /// Maximum rows per Parquet row group.
    #[arg(long, default_value_t = DEFAULT_PARQUET_ROW_GROUP_ROWS)]
    parquet_row_group_rows: usize,
    /// Optional Parquet data page row limit.
    #[arg(long)]
    parquet_page_rows: Option<usize>,
    /// Enable Parquet split-block Bloom filters on all columns.
    #[arg(long)]
    parquet_bloom_filter: bool,
    /// Container layout for `.goose` v2 output.
    #[arg(long, value_enum, default_value_t = GooseLayout::PerTable)]
    goose_layout: GooseLayout,
    /// Optimization profile for `.goose` v2 output.
    #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
    goose_profile: ProfileArg,
    /// Optional `.goose` v2 compression override (zstd, lz4, none).
    #[arg(long)]
    goose_compression: Option<String>,
    /// Optional target rows per `.goose` stripe (default 131,072).
    #[arg(long)]
    goose_stripe_rows: Option<usize>,
    /// Optional target rows per `.goose` page (default 4,096).
    #[arg(long)]
    goose_page_rows: Option<usize>,
}

const SEGMENTS: [&str; 5] = [
    "BUILDING",
    "AUTOMOBILE",
    "FURNITURE",
    "HOUSEHOLD",
    "MACHINERY",
];

// Each bucket covers ranks [first, min(2*first-1, population)]. Its height bounds
// r^-s throughout the bucket. Rejection within it restores the exact rank weights.
struct Bucket {
    first: u64,
    last: u64,
    cumulative: f64,
}

struct Skew {
    seed: u64,
    population: u64,
    offset: u64,
    stride: u64,
    inverse: u64,
    exponent: f64,
    buckets: Vec<Bucket>,
    total: f64,
}

impl Skew {
    fn new(seed: u64, population: u64, exponent: f64) -> Self {
        let mut rng = Pcg32::new(seed, 0);
        let offset = rng.random_range(0..population);
        // Permute ranks across the key domain so hot customers need not be contiguous.
        let (stride, inverse) = loop {
            let stride = rng.random_range(1..population as i64);
            let egcd = stride.extended_gcd(&(population as i64));
            if egcd.gcd == 1 {
                break (stride as u64, egcd.x.rem_euclid(population as i64) as u64);
            }
        };
        let mut buckets = Vec::new();
        let mut total = 0.0;
        let mut first = 1;
        while first <= population {
            let last = (first * 2 - 1).min(population);
            total += (last - first + 1) as f64 * (first as f64).powf(-exponent);
            buckets.push(Bucket {
                first,
                last,
                cumulative: total,
            });
            first *= 2;
        }
        Self {
            seed,
            population,
            offset,
            stride,
            inverse,
            exponent,
            buckets,
            total,
        }
    }

    fn customer(&self, order_key: i64) -> i64 {
        // A separate stream per global order key makes the result independent of sharding.
        let mut rng = Pcg32::new(self.seed, order_key as u64);
        loop {
            let draw = rng.random_range(0.0..self.total);
            let bucket = &self.buckets[self.buckets.partition_point(|b| b.cumulative <= draw)];
            let rank = rng.random_range(bucket.first..=bucket.last);
            if rng.random::<f64>() < (bucket.first as f64 / rank as f64).powf(self.exponent) {
                return self.key_at_rank(rank);
            }
        }
    }

    fn key_at_rank(&self, rank: u64) -> i64 {
        (1 + ((rank - 1) * self.stride + self.offset) % self.population) as i64
    }

    fn segment(&self, customer_key: i64) -> &'static str {
        let rank = ((customer_key as u64 - 1 + self.population - self.offset) * self.inverse)
            % self.population;
        SEGMENTS[(rank * SEGMENTS.len() as u64 / self.population) as usize]
    }

    fn transform(&self, batch: RecordBatch, table: &str, correlate: bool) -> Result<RecordBatch> {
        let (key, target) = match table {
            "orders" => ("o_orderkey", "o_custkey"),
            "customer" if correlate => ("c_custkey", "c_mktsegment"),
            _ => return Ok(batch),
        };
        let schema = batch.schema();
        let keys = batch
            .column(schema.index_of(key)?)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected integer key")?;
        let mut columns = batch.columns().to_vec();
        columns[schema.index_of(target)?] = if table == "orders" {
            Arc::new(Int64Array::from_iter_values(
                keys.values().iter().map(|k| self.customer(*k)),
            ))
        } else {
            Arc::new(StringViewArray::from_iter_values(
                keys.values().iter().map(|k| self.segment(*k)),
            ))
        };
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

fn parse_parquet_compression(spec: &str) -> Result<(Compression, String)> {
    let norm = spec.trim().to_ascii_lowercase();
    match norm.as_str() {
        "zstd" | "zstd3" => Ok((Compression::ZSTD(ZstdLevel::try_new(3)?), "zstd(3)".into())),
        "zstd1" => Ok((Compression::ZSTD(ZstdLevel::try_new(1)?), "zstd(1)".into())),
        "snappy" => Ok((Compression::SNAPPY, "snappy".into())),
        "lz4" | "lz4_raw" => Ok((Compression::LZ4_RAW, "lz4_raw".into())),
        "uncompressed" | "none" => Ok((Compression::UNCOMPRESSED, "uncompressed".into())),
        other => {
            if let Some(level) = other
                .strip_prefix("zstd(")
                .and_then(|rest| rest.strip_suffix(')'))
            {
                let lvl: i32 = level.parse()?;
                return Ok((
                    Compression::ZSTD(ZstdLevel::try_new(lvl)?),
                    format!("zstd({lvl})"),
                ));
            }
            Err(format!("unsupported --parquet-compression '{other}'").into())
        }
    }
}

fn build_parquet_props(
    args: &Args,
    schema: &goose_ir::Schema,
) -> Result<(WriterProperties, String)> {
    let (compression, compression_label) = match &args.parquet_compression {
        Some(spec) => parse_parquet_compression(spec)?,
        None => match args.parquet_profile {
            ProfileArg::FastQuery => (Compression::SNAPPY, "snappy".into()),
            ProfileArg::Balanced | ProfileArg::CompactArchive => {
                (Compression::ZSTD(ZstdLevel::try_new(3)?), "zstd(3)".into())
            }
        },
    };
    let row_group_rows = args.parquet_row_group_rows.max(1);
    let mut builder = WriterProperties::builder()
        .set_compression(compression)
        .set_max_row_group_row_count(Some(row_group_rows))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_dictionary_enabled(true)
        .set_dictionary_page_size_limit(PARQUET_DICT_PAGE_BYTES)
        .set_bloom_filter_enabled(args.parquet_bloom_filter);
    if let Some(page_rows) = args.parquet_page_rows {
        builder = builder.set_data_page_row_count_limit(page_rows.max(1));
    }
    for field in &schema.fields {
        let col_path = ColumnPath::from(field.name.clone());
        let target_page = row_group_rows.saturating_mul(field.data_type.nominal_byte_width()) / 8;
        let page = target_page.clamp(PARQUET_MIN_DATA_PAGE_BYTES, PARQUET_MAX_DATA_PAGE_BYTES);
        let page = (page + 32 * 1024) / (64 * 1024) * (64 * 1024);
        builder = builder.set_column_data_page_size_limit(col_path.clone(), page.max(1024));
        if args.parquet_profile == ProfileArg::CompactArchive && field.data_type.is_float() {
            builder = builder.set_column_encoding(col_path, Encoding::BYTE_STREAM_SPLIT);
        }
    }
    Ok((builder.build(), compression_label))
}

fn build_goose_options(args: &Args) -> GooseWriteOptions {
    GooseWriteOptions {
        profile: args.goose_profile.to_encoder_profile(),
        compression: args.goose_compression.clone(),
        stripe_rows: args.goose_stripe_rows,
        page_rows: args.goose_page_rows,
        ..GooseWriteOptions::default()
    }
}

fn tpch_sort_keys(table: &str) -> Vec<GooseSortKey> {
    match table {
        "region" => vec![GooseSortKey::asc("r_regionkey")],
        "nation" => vec![GooseSortKey::asc("n_nationkey")],
        "supplier" => vec![GooseSortKey::asc("s_suppkey")],
        "customer" => vec![GooseSortKey::asc("c_custkey")],
        "part" => vec![GooseSortKey::asc("p_partkey")],
        "partsupp" => vec![
            GooseSortKey::asc("ps_partkey"),
            GooseSortKey::asc("ps_suppkey"),
        ],
        "orders" => vec![GooseSortKey::asc("o_orderkey")],
        "lineitem" => vec![
            GooseSortKey::asc("l_orderkey"),
            GooseSortKey::asc("l_linenumber"),
        ],
        _ => Vec::new(),
    }
}

fn generate(args: &Args) -> Result<()> {
    if !(0.001..=1000.0).contains(&args.sf) {
        return Err("sf must be between 0.001 and 1000".into());
    }
    // At tiny fractional scales the base supplier bridge can pick one supplier twice.
    let suppliers = SupplierGenerator::calculate_row_count(args.sf, 1, 1);
    let part_keys = PartGenerator::calculate_row_count(args.sf, 1, 1);
    if (0..=(part_keys - 1) / suppliers).any(|group| {
        let step = suppliers / 4 + group;
        (1..4).any(|distance| distance * step % suppliers == 0)
    }) {
        return Err(
            "scale produces duplicate part/supplier keys; try 0.01, 0.1, or a larger scale".into(),
        );
    }
    if !(1..=args.parts).contains(&args.part) {
        return Err("part must be between 1 and parts".into());
    }
    if !args.zipf.is_finite() || args.zipf < 0.0 || (args.correlate && args.zipf == 0.0) {
        return Err("zipf must be finite and nonnegative; correlate requires positive zipf".into());
    }
    if args.parquet_row_group_rows == 0 {
        return Err("parquet-row-group-rows must be positive".into());
    }
    if args.parquet_page_rows == Some(0) {
        return Err("parquet-page-rows must be positive".into());
    }
    if args.goose_stripe_rows == Some(0) {
        return Err("goose-stripe-rows must be positive".into());
    }
    if args.goose_page_rows == Some(0) {
        return Err("goose-page-rows must be positive".into());
    }
    if args.out.try_exists()? {
        return Err(format!("output already exists: {}", args.out.display()).into());
    }
    let parent = args
        .out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let staging = tempfile::Builder::new()
        .prefix(".tpchgen-")
        .tempdir_in(parent)?;
    let (sf, part, parts) = (args.sf, args.part, args.parts);
    let skew = (args.zipf > 0.0).then(|| {
        Skew::new(
            args.seed,
            CustomerGenerator::calculate_row_count(sf, 1, 1) as u64,
            args.zipf,
        )
    });

    let goose_options = build_goose_options(args);

    let mut counts = BTreeMap::new();
    let mut parquet_bytes = BTreeMap::new();
    let mut parquet_compression_label = None;
    let mut goose_bytes = BTreeMap::new();
    let mut goose_footer_bytes = BTreeMap::new();

    let mut write = |name: &str, reader: &mut dyn RecordBatchReader| -> Result<()> {
        let arrow_schema = reader.schema();
        let goose_schema = Arc::new(schema_from_arrow(arrow_schema.as_ref())?);

        let mut pq_writer = if args.format.writes_parquet() {
            let (props, label) = build_parquet_props(args, &goose_schema)?;
            parquet_compression_label = Some(label);
            let file = File::create(staging.path().join(format!("{name}.parquet")))?;
            Some(ArrowWriter::try_new(file, arrow_schema, Some(props))?)
        } else {
            None
        };

        let sort_keys = tpch_sort_keys(name);
        let mut per_table_goose = if args.format.writes_goose() {
            Some(GooseFileWriter::create_with_options(
                staging.path().join(format!("{name}.goose")),
                &goose_schema,
                goose_options.clone(),
                &sort_keys,
                goose_lakehouse::sink::SinkWriteMode::Overwrite,
            )?)
        } else {
            None
        };

        let mut rows = 0_u64;
        if part == 1 || !matches!(name, "nation" | "region") {
            for batch in reader {
                let batch = batch?;
                let batch = match &skew {
                    Some(skew) => skew.transform(batch, name, args.correlate)?,
                    None => batch,
                };
                rows += batch.num_rows() as u64;
                if let Some(writer) = pq_writer.as_mut() {
                    writer.write(&batch)?;
                }
                if let Some(writer) = per_table_goose.as_mut() {
                    let rv = record_batch_to_row_vector(&batch, &goose_schema)?;
                    writer.write_batch(&rv)?;
                }
            }
        }
        if let Some(writer) = pq_writer {
            writer.close()?;
            let size = fs::metadata(staging.path().join(format!("{name}.parquet")))?.len();
            parquet_bytes.insert(name.to_owned(), size);
        }
        if let Some(writer) = per_table_goose {
            let summary = writer.finish()?;
            goose_bytes.insert(name.to_owned(), summary.file_bytes);
            goose_footer_bytes.insert(name.to_owned(), summary.footer_compressed_bytes);
        }
        counts.insert(name.to_owned(), rows);
        Ok(())
    };
    write(
        "region",
        &mut RegionArrow::new(RegionGenerator::new(sf, part, parts)),
    )?;
    write(
        "nation",
        &mut NationArrow::new(NationGenerator::new(sf, part, parts)),
    )?;
    write(
        "supplier",
        &mut SupplierArrow::new(SupplierGenerator::new(sf, part, parts)),
    )?;
    write(
        "customer",
        &mut CustomerArrow::new(CustomerGenerator::new(sf, part, parts)),
    )?;
    write(
        "part",
        &mut PartArrow::new(PartGenerator::new(sf, part, parts)),
    )?;
    write(
        "partsupp",
        &mut PartSuppArrow::new(PartSuppGenerator::new(sf, part, parts)),
    )?;
    write(
        "orders",
        &mut OrderArrow::new(OrderGenerator::new(sf, part, parts)),
    )?;
    write(
        "lineitem",
        &mut LineItemArrow::new(LineItemGenerator::new(sf, part, parts)),
    )?;

    let mut manifest = json!({
        "version": 1,
        "format": args.format.as_str(),
        "sf": sf,
        "part": part,
        "parts": parts,
        "seed": args.seed,
        "zipf": args.zipf,
        "correlate": args.correlate,
        "rows": counts,
    });
    if args.format.writes_parquet() {
        let total_bytes: u64 = parquet_bytes.values().sum();
        manifest["parquet"] = json!({
            "profile": args.parquet_profile.as_str(),
            "compression": parquet_compression_label,
            "row_group_rows": args.parquet_row_group_rows,
            "page_rows": args.parquet_page_rows,
            "page_index": true,
            "bloom_filter": args.parquet_bloom_filter,
            "total_bytes": total_bytes,
            "bytes": parquet_bytes,
        });
    }
    if args.format.writes_goose() {
        let total_bytes: u64 = goose_bytes.values().sum();
        let total_footer_bytes: u64 = goose_footer_bytes.values().sum();
        manifest["goose"] = json!({
            "layout": args.goose_layout.as_str(),
            "profile": args.goose_profile.as_str(),
            "compression": args.goose_compression,
            "stripe_rows": args.goose_stripe_rows,
            "page_rows": args.goose_page_rows,
            "total_bytes": total_bytes,
            "footer_compressed_bytes": total_footer_bytes,
            "bytes": goose_bytes,
            "footer_bytes": goose_footer_bytes,
        });
    }
    fs::write(
        staging.path().join("manifest.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    fs::rename(staging.path(), &args.out)?;
    Ok(())
}

fn main() -> Result<()> {
    generate(&Args::parse())
}

#[cfg(test)]
mod tests {
    use goose_io::TableSource;
    use goose_io::credentials::StorageCredentials;
    use goose_lakehouse::GooseFile;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use crate::*;

    fn default_test_args(out: PathBuf) -> Args {
        Args {
            out,
            sf: 0.01,
            format: OutputFormat::Parquet,
            zipf: 0.0,
            seed: 1,
            correlate: false,
            part: 1,
            parts: 1,
            parquet_profile: ProfileArg::Balanced,
            parquet_compression: None,
            parquet_row_group_rows: DEFAULT_PARQUET_ROW_GROUP_ROWS,
            parquet_page_rows: None,
            parquet_bloom_filter: false,
            goose_layout: GooseLayout::PerTable,
            goose_profile: ProfileArg::Balanced,
            goose_compression: None,
            goose_stripe_rows: None,
            goose_page_rows: None,
        }
    }

    #[test]
    fn finite_zipf_frequencies_and_correlated_segments() {
        let skew = Skew::new(17, 100, 1.2);
        let mut observed = [0_u64; 100];
        for order in 1..=100_000 {
            let key = skew.customer(order);
            observed[key as usize - 1] += 1;
        }
        let normalizer: f64 = (1..=100u32).map(|r| f64::from(r).powf(-1.2)).sum();
        for rank in [1, 2, 5, 10, 50, 100] {
            let key = skew.key_at_rank(rank) - 1;
            let expected = 100_000.0 * (rank as f64).powf(-1.2) / normalizer;
            assert!((observed[key as usize] as f64 - expected).abs() < 6.0 * expected.sqrt());
        }
        assert_eq!(skew.segment(1 + skew.offset as i64), "BUILDING");
        for segment in SEGMENTS {
            assert_eq!(
                (1..=100).filter(|k| skew.segment(*k) == segment).count(),
                20
            );
        }
    }

    #[test]
    fn shards_reproduce_whole_order_keys_and_small_dimensions() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut args = default_test_args(root.path().join("all"));
        args.zipf = 1.2;
        args.seed = 7;
        args.correlate = true;
        generate(&args)?;
        assert!(generate(&args).is_err());
        fn orders(path: &Path) -> Result<Vec<(i64, i64)>> {
            let file = File::open(path.join("orders.parquet"))?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
            let mut rows = vec![];
            for batch in reader {
                let batch = batch?;
                let col = |name| -> Result<&Int64Array> {
                    Ok(batch
                        .column_by_name(name)
                        .ok_or("missing key")?
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("wrong key type")?)
                };
                rows.extend(
                    col("o_orderkey")?
                        .values()
                        .iter()
                        .copied()
                        .zip(col("o_custkey")?.values().iter().copied()),
                );
            }
            Ok(rows)
        }
        let whole = orders(&args.out)?;
        let mut shards = vec![];
        args.parts = 2;
        for part in 1..=2 {
            args.part = part;
            args.out = root.path().join(part.to_string());
            generate(&args)?;
            shards.extend(orders(&args.out)?);
            let manifest: serde_json::Value =
                serde_json::from_slice(&fs::read(args.out.join("manifest.json"))?)?;
            assert_eq!(manifest["rows"]["nation"], if part == 1 { 25 } else { 0 });
            assert_eq!(manifest["rows"]["region"], if part == 1 { 5 } else { 0 });
        }
        assert_eq!(shards, whole);
        assert!(whole.iter().all(|(_, c)| (1..=1500).contains(c)));
        Ok(())
    }

    #[test]
    fn dual_format_generates_aligned_page_indexed_parquet_and_goose() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut args = default_test_args(root.path().join("both"));
        args.format = OutputFormat::Both;
        args.parquet_bloom_filter = true;
        args.goose_page_rows = Some(2_048);
        generate(&args)?;

        let manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(args.out.join("manifest.json"))?)?;
        assert_eq!(manifest["format"], "both");
        assert_eq!(manifest["parquet"]["page_index"], true);
        assert_eq!(manifest["parquet"]["bloom_filter"], true);
        assert_eq!(manifest["goose"]["layout"], "per-table");
        assert!(manifest["parquet"]["total_bytes"].as_u64().unwrap() > 0);
        assert!(manifest["goose"]["total_bytes"].as_u64().unwrap() > 0);

        // Verify Parquet writes ColumnIndex + OffsetIndex (PageIndex) and BloomFilter.
        let pq_file = File::open(args.out.join("lineitem.parquet"))?;
        let pq_builder = ParquetRecordBatchReaderBuilder::try_new(pq_file)?;
        let col0 = pq_builder.metadata().row_group(0).column(0);
        assert!(col0.column_index_range().is_some());
        assert!(col0.offset_index_range().is_some());
        assert!(col0.bloom_filter_offset().is_some());

        let mut pq_orderkeys = Vec::new();
        for batch in pq_builder.build()? {
            let batch = batch?;
            let col = batch
                .column_by_name("l_orderkey")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            pq_orderkeys.extend(col.values().iter().copied());
        }

        // Verify `.goose` v1 file has matching rows, identical sort order, and declared sort_keys.
        let file = GooseFile::open_location(
            &args.out.join("lineitem.goose").to_string_lossy(),
            StorageCredentials::default(),
        )?;
        assert_eq!(
            file.format_version(),
            goose_lakehouse::goose_format::file::FILE_VERSION
        );
        assert_eq!(
            file.sort_keys(),
            vec![
                GooseSortKey::asc("l_orderkey"),
                GooseSortKey::asc("l_linenumber"),
            ]
        );
        let source = file.open_table("lineitem");
        assert!(matches!(
            source.estimated_row_count(),
            Some(goose_ir::stats::Estimate::Exact { value, .. }) if value == pq_orderkeys.len() as u64
        ));
        assert!(pq_orderkeys.windows(2).all(|w| w[0] <= w[1]));
        Ok(())
    }
}
