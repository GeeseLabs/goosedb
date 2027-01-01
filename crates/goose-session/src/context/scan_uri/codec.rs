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

//! Encoding and decoding for internal `goose_scan://` table-function URIs and options.

use std::collections::BTreeMap;

fn encode_sql_scan_param(raw: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' | b':' => {
                out.push(b as char);
            }
            _ => {
                write!(out, "%{b:02X}").expect("writing to a string cannot fail");
            }
        }
    }
    out
}

pub(crate) fn encode_table_function_uri(
    spec: &goose_sql::TableFunctionSpec,
) -> exn::Result<String, goose_io::IoError> {
    use std::fmt::Write;

    use goose_sql::SampleCatalogKind;
    use goose_sql::TableFunctionSpec;

    match spec {
        TableFunctionSpec::Range {
            inclusive,
            start,
            stop,
            step,
            unit,
        } => {
            let kind = if *inclusive {
                "generate_series"
            } else {
                "range"
            };
            let mut uri = format!("goose_scan://{kind}?start={start}&stop={stop}&step={step}");
            if let Some(unit) = unit {
                uri.push_str("&unit=");
                uri.push_str(unit);
            }
            Ok(uri)
        }
        TableFunctionSpec::Sample {
            dataset,
            table,
            scale_factor,
            seed,
        } => {
            let mut uri = format!("goose_scan://sample?dataset={dataset}&table={table}");
            if let Some(sf) = scale_factor {
                write!(uri, "&sf={sf}").expect("writing to a string cannot fail");
            }
            if let Some(seed) = seed {
                write!(uri, "&seed={seed}").expect("writing to a string cannot fail");
            }
            Ok(uri)
        }
        TableFunctionSpec::SampleCatalog(kind) => Ok(match kind {
            SampleCatalogKind::SampleDatasets => "goose_scan://sample_datasets?".to_owned(),
            SampleCatalogKind::SampleQueries { dataset: None } => {
                "goose_scan://sample_queries?".to_owned()
            }
            SampleCatalogKind::SampleQueries {
                dataset: Some(dataset),
            } => format!("goose_scan://sample_queries?dataset={dataset}"),
        }),
        TableFunctionSpec::IcebergSnapshot { table, time_travel } => {
            let mut out = format!(
                "goose_scan://iceberg_snapshot?uri={}",
                encode_sql_scan_param(table)
            );
            match time_travel {
                goose_sql::TimeTravel::SnapshotId(id) => {
                    write!(out, "&snapshot_id={id}").expect("writing to a string cannot fail");
                }
                goose_sql::TimeTravel::TimestampMs(ts) => {
                    write!(out, "&as_of_timestamp_ms={ts}")
                        .expect("writing to a string cannot fail");
                }
                goose_sql::TimeTravel::Branch(branch) => {
                    write!(out, "&branch={}", encode_sql_scan_param(branch))
                        .expect("writing to a string cannot fail");
                }
                goose_sql::TimeTravel::Tag(tag) => {
                    write!(out, "&tag={}", encode_sql_scan_param(tag))
                        .expect("writing to a string cannot fail");
                }
            }
            Ok(out)
        }
        TableFunctionSpec::IcebergMetadata {
            table,
            metadata_table,
        } => Ok(format!(
            "goose_scan://{}?uri={}",
            metadata_table.table_function_name(),
            encode_sql_scan_param(table),
        )),
        TableFunctionSpec::IcebergDiff {
            location,
            from_snapshot_id,
            to_snapshot_id,
        } => {
            let mut out = format!(
                "goose_scan://iceberg_diff?uri={}",
                encode_sql_scan_param(location)
            );
            if let Some(id) = from_snapshot_id {
                write!(out, "&from_snapshot_id={id}").expect("writing to a string cannot fail");
            }
            if let Some(id) = to_snapshot_id {
                write!(out, "&to_snapshot_id={id}").expect("writing to a string cannot fail");
            }
            Ok(out)
        }
        TableFunctionSpec::File {
            format,
            location,
            time_travel,
            options,
        } => {
            let mut out = format!(
                "goose_scan://{format}?uri={}",
                encode_sql_scan_param(location)
            );
            match time_travel {
                Some(goose_sql::TimeTravel::SnapshotId(id)) => {
                    write!(out, "&snapshot_id={id}").expect("writing to a string cannot fail");
                }
                Some(goose_sql::TimeTravel::TimestampMs(ts)) => {
                    write!(out, "&as_of_timestamp_ms={ts}")
                        .expect("writing to a string cannot fail");
                }
                Some(goose_sql::TimeTravel::Branch(branch)) => {
                    write!(out, "&branch={}", encode_sql_scan_param(branch))
                        .expect("writing to a string cannot fail");
                }
                Some(goose_sql::TimeTravel::Tag(tag)) => {
                    write!(out, "&tag={}", encode_sql_scan_param(tag))
                        .expect("writing to a string cannot fail");
                }
                None => {}
            }
            if let Some(table) = &options.table {
                write!(out, "&table={}", encode_sql_scan_param(table))
                    .expect("writing to a string cannot fail");
            }
            for (key, byte) in [
                ("delimiter", options.delimiter),
                ("quote", options.quote),
                ("escape", options.escape),
            ] {
                if let Some(byte) = byte {
                    let s = std::str::from_utf8(std::slice::from_ref(&byte))
                        .expect("single-byte option is ASCII UTF-8");
                    write!(out, "&{key}={}", encode_sql_scan_param(s))
                        .expect("writing to a string cannot fail");
                }
            }
            for (key, flag) in [
                ("header", options.header),
                ("all_varchar", options.all_varchar),
                ("null_padding", options.null_padding),
                ("ignore_errors", options.ignore_errors),
                ("filename", options.filename),
            ] {
                if let Some(flag) = flag {
                    write!(out, "&{key}={flag}").expect("writing to a string cannot fail");
                }
            }
            if let Some(sample_size) = options.sample_size {
                write!(out, "&sample_size={sample_size}").expect("writing to a string cannot fail");
            }
            for nullstr in &options.null_strings {
                write!(out, "&nullstr={}", encode_sql_scan_param(nullstr))
                    .expect("writing to a string cannot fail");
            }
            for (col, dt) in &options.column_types {
                write!(
                    out,
                    "&column_type={}",
                    encode_sql_scan_param(&format!("{col}={dt}"))
                )
                .expect("writing to a string cannot fail");
            }
            for (col, dt) in &options.column_type_hints {
                write!(
                    out,
                    "&column_type_hint={}",
                    encode_sql_scan_param(&format!("{col}={dt}"))
                )
                .expect("writing to a string cannot fail");
            }
            for dt in &options.column_type_positions {
                write!(
                    out,
                    "&column_type_pos={}",
                    encode_sql_scan_param(&dt.to_string())
                )
                .expect("writing to a string cannot fail");
            }
            Ok(out)
        }
        TableFunctionSpec::CustomFormat {
            driver,
            location,
            options,
        } => {
            if options.contains_key("uri") || options.contains_key("") {
                exn::bail!(goose_io::IoError::invalid_sql(
                    "Invalid custom scan option name"
                ));
            }
            let mut out = format!(
                "goose_scan://{driver}?uri={}",
                encode_sql_scan_param(location)
            );
            for (name, value) in options {
                write!(
                    out,
                    "&{}={}",
                    encode_sql_scan_param(name),
                    encode_sql_scan_param(value)
                )
                .expect("writing to a string cannot fail");
            }
            Ok(out)
        }
    }
}

#[cfg(feature = "test-utils")]
pub(crate) fn scan_uri_key(
    format: &str,
    location: &str,
    options: &BTreeMap<String, String>,
) -> exn::Result<String, goose_io::IoError> {
    if location.trim().is_empty() || options.keys().any(|key| key.is_empty()) {
        exn::bail!(goose_io::IoError::invalid_sql(
            "Scan location and option keys must not be empty"
        ));
    }
    if options.contains_key("uri") {
        exn::bail!(goose_io::IoError::invalid_sql(
            "The uri scan option is reserved"
        ));
    }
    let mut uri = format!("goose_scan://{format}?uri=");
    push_scan_param(&mut uri, location.trim());
    for (key, value) in options {
        uri.push('&');
        push_scan_param(&mut uri, key);
        uri.push('=');
        push_scan_param(&mut uri, value);
    }
    Ok(uri)
}

#[cfg(feature = "test-utils")]
fn push_scan_param(out: &mut String, value: &str) {
    use std::fmt::Write;
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            write!(out, "%{byte:02X}").expect("writing a string succeeds");
        }
    }
}

pub(crate) fn parse_custom_scan_query(
    query: &str,
) -> exn::Result<(String, BTreeMap<String, String>), goose_io::IoError> {
    let mut options = BTreeMap::new();
    for pair in query.split('&') {
        let (key, value) = pair
            .split_once('=')
            .ok_or_else(|| goose_io::IoError::invalid_sql("Invalid custom scan option"))?;
        let key = percent_decode_scan_param(key)?;
        if key.is_empty()
            || options
                .insert(key, percent_decode_scan_param(value)?)
                .is_some()
        {
            exn::bail!(goose_io::IoError::invalid_sql(
                "Empty or duplicate custom scan option"
            ));
        }
    }
    let location = options
        .remove("uri")
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| goose_io::IoError::invalid_sql("Missing location for custom scan"))?;
    Ok((location, options))
}

pub(crate) fn percent_decode_scan_param(raw: &str) -> exn::Result<String, goose_io::IoError> {
    goose_io::percent::decode_strict(raw, &[]).map_err(|error| {
        let message = match error {
            goose_io::percent::PercentDecodeError::InvalidUtf8 => "Scan parameter is not UTF-8",
            _ => "Invalid percent escape in scan parameter",
        };
        exn::Exn::new(goose_io::IoError::invalid_sql(message))
    })
}

pub(crate) struct ScanUriOptions {
    pub(crate) uri: String,
    pub(crate) table: Option<String>,
    pub(crate) metadata_table: Option<String>,
    pub(crate) snapshot_id: Option<i64>,
    pub(crate) as_of_timestamp_ms: Option<i64>,
    pub(crate) branch: Option<String>,
    pub(crate) tag: Option<String>,
    pub(crate) from_snapshot_id: Option<i64>,
    pub(crate) to_snapshot_id: Option<i64>,
    pub(crate) text_options: goose_io::TextScanOptions,
}

pub(crate) fn parse_scan_uri_options(
    kind: &str,
    query: &str,
    canonical_name: &str,
) -> exn::Result<ScanUriOptions, goose_io::IoError> {
    let mut uri: Option<String> = None;
    let mut table = None;
    let mut metadata_table = None;
    let mut snapshot_id: Option<i64> = None;
    let mut as_of_timestamp_ms: Option<i64> = None;
    let mut branch: Option<String> = None;
    let mut tag: Option<String> = None;
    let mut from_snapshot_id: Option<i64> = None;
    let mut to_snapshot_id: Option<i64> = None;
    let mut text_options = goose_io::TextScanOptions::default();

    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        match k {
            "uri" => uri = Some(percent_decode_scan_param(v)?),
            "table" if kind == "goose" => table = Some(percent_decode_scan_param(v)?),
            "metadata_table" if kind == "iceberg_metadata" => {
                metadata_table = Some(percent_decode_scan_param(v)?);
            }
            "snapshot_id" => {
                snapshot_id = Some(v.parse::<i64>().map_err(|e| {
                    goose_io::IoError::invalid_sql(format!(
                        "Invalid Iceberg snapshot_id '{v}': {e}"
                    ))
                })?);
            }
            "as_of_timestamp_ms" if matches!(kind, "iceberg" | "iceberg_snapshot") => {
                as_of_timestamp_ms = Some(v.parse::<i64>().map_err(|e| {
                    goose_io::IoError::invalid_sql(format!(
                        "Invalid Iceberg as_of_timestamp_ms '{v}': {e}"
                    ))
                })?);
            }
            "branch" if matches!(kind, "iceberg" | "iceberg_snapshot") => {
                let decoded = percent_decode_scan_param(v)?;
                if decoded.trim().is_empty() {
                    exn::bail!(goose_io::IoError::invalid_sql(
                        "Iceberg branch selector must be non-empty"
                    ));
                }
                branch = Some(decoded);
            }
            "tag" if matches!(kind, "iceberg" | "iceberg_snapshot") => {
                let decoded = percent_decode_scan_param(v)?;
                if decoded.trim().is_empty() {
                    exn::bail!(goose_io::IoError::invalid_sql(
                        "Iceberg tag selector must be non-empty"
                    ));
                }
                tag = Some(decoded);
            }
            "from_snapshot_id" if kind == "iceberg_diff" => {
                from_snapshot_id = Some(v.parse::<i64>().map_err(|e| {
                    goose_io::IoError::invalid_sql(format!(
                        "Invalid Iceberg from_snapshot_id '{v}': {e}"
                    ))
                })?);
            }
            "to_snapshot_id" if kind == "iceberg_diff" => {
                to_snapshot_id = Some(v.parse::<i64>().map_err(|e| {
                    goose_io::IoError::invalid_sql(format!(
                        "Invalid Iceberg to_snapshot_id '{v}': {e}"
                    ))
                })?);
            }
            "delimiter" | "quote" | "escape" if matches!(kind, "csv" | "tsv") => {
                let decoded = percent_decode_scan_param(v)?;
                let [byte] = decoded.as_bytes() else {
                    exn::bail!(goose_io::IoError::invalid_sql(format!(
                        "'{k}' requires a single byte"
                    )));
                };
                match k {
                    "delimiter" => text_options.delimiter = Some(*byte),
                    "escape" => text_options.escape = Some(*byte),
                    _ => text_options.quote = *byte,
                }
            }
            "filename"
                if matches!(
                    kind,
                    "parquet" | "avro" | "csv" | "tsv" | "jsonl" | "ndjson"
                ) =>
            {
                text_options.filename = v
                    .parse()
                    .map_err(|_| goose_io::IoError::invalid_sql("Invalid filename boolean"))?;
            }
            "sample_size" if matches!(kind, "csv" | "tsv") => {
                text_options.sample_size =
                    v.parse::<usize>().ok().filter(|n| *n > 0).ok_or_else(|| {
                        goose_io::IoError::invalid_sql("sample_size requires a positive integer")
                    })?;
            }
            "all_varchar" | "null_padding" if matches!(kind, "csv" | "tsv") => {
                let value = v
                    .parse()
                    .map_err(|_| goose_io::IoError::invalid_sql(format!("Invalid {k} boolean")))?;
                if k == "all_varchar" {
                    text_options.all_varchar = value;
                } else {
                    text_options.null_padding = value;
                }
            }
            "header" if matches!(kind, "csv" | "tsv") => {
                text_options.has_header = Some(
                    v.parse()
                        .map_err(|_| goose_io::IoError::invalid_sql("Invalid header boolean"))?,
                );
            }
            "ignore_errors" if matches!(kind, "csv" | "tsv" | "jsonl" | "ndjson") => {
                text_options.ignore_errors = v
                    .parse()
                    .map_err(|_| goose_io::IoError::invalid_sql("Invalid ignore_errors boolean"))?;
            }
            "nullstr" if matches!(kind, "csv" | "tsv") => text_options
                .null_strings
                .get_or_insert_with(Vec::new)
                .push(percent_decode_scan_param(v)?),
            "column_type" | "column_type_hint" if matches!(kind, "csv" | "tsv") => {
                let decoded = percent_decode_scan_param(v)?;
                let Some((col, ty_str)) = decoded.rsplit_once('=') else {
                    exn::bail!(goose_io::IoError::invalid_sql(format!(
                        "Invalid {k} scan option '{decoded}'"
                    )));
                };
                if col.is_empty() {
                    exn::bail!(goose_io::IoError::invalid_sql(format!(
                        "Empty column name in {k} scan option"
                    )));
                }
                if k == "column_type_hint" {
                    text_options.allow_unmatched_column_types = true;
                }
                text_options.column_types.insert(
                    col.to_owned(),
                    goose_io::TextScanOptions::parse_column_type(ty_str)?,
                );
            }
            "column_type_pos" if matches!(kind, "csv" | "tsv") => {
                let decoded = percent_decode_scan_param(v)?;
                text_options
                    .positional_column_types
                    .push(goose_io::TextScanOptions::parse_column_type(&decoded)?);
            }
            _ => exn::bail!(goose_io::IoError::invalid_sql(format!(
                "Unknown '{kind}' scan option '{k}'"
            ))),
        }
    }

    let selector_count = usize::from(snapshot_id.is_some())
        + usize::from(as_of_timestamp_ms.is_some())
        + usize::from(branch.is_some())
        + usize::from(tag.is_some());
    if selector_count > 1 {
        exn::bail!(goose_io::IoError::invalid_sql(
            "Cannot combine multiple Iceberg time-travel selectors (snapshot_id, as_of_timestamp_ms, branch, tag)"
        ));
    }
    let uri = uri.filter(|u| !u.is_empty()).ok_or_else(|| {
        goose_io::IoError::invalid_sql(format!("Missing uri parameter in '{canonical_name}'"))
    })?;
    Ok(ScanUriOptions {
        uri,
        table,
        metadata_table,
        snapshot_id,
        as_of_timestamp_ms,
        branch,
        tag,
        from_snapshot_id,
        to_snapshot_id,
        text_options,
    })
}
