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

//! Names shared by startup validation, SQL binding, and system catalog discovery.

/// Syntax recognized by the binder outside normal overload lookup.
pub const SYNTAX_SQL_FUNCTIONS: &[&str] = &[
    "ARRAY",
    "COUNT_IF",
    "IF",
    "MOD",
    "NOW",
    "CURRENT_TIMESTAMP",
    "CURRENT_DATE",
    "CURRENT_CATALOG",
    "CURRENT_DATABASE",
    "CURRENT_SCHEMA",
    "CURRENT_SCHEMAS",
    "CURRENT_SETTING",
    "CURRENT_USER",
    "SESSION_USER",
    "USER",
    "VERSION",
];

/// One built-in table function and its accepted call shapes.
#[derive(Clone, Copy, Debug)]
pub struct TableFunctionSignature {
    pub name: &'static str,
    pub signatures: &'static str,
}

/// Every built-in table function. Binder dispatch, typo suggestions and `system.functions`
/// all read this list.
pub const TABLE_FUNCTIONS: &[TableFunctionSignature] = &[
    TableFunctionSignature {
        name: "read_parquet",
        signatures: "read_parquet(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_csv",
        signatures: "read_csv(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_tsv",
        signatures: "read_tsv(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_jsonl",
        signatures: "read_jsonl(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_avro",
        signatures: "read_avro(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_goose",
        signatures: "read_goose(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_iceberg",
        signatures: "read_iceberg(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "iceberg_snapshots",
        signatures: "iceberg_snapshots(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_history",
        signatures: "iceberg_history(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_files",
        signatures: "iceberg_files(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_manifests",
        signatures: "iceberg_manifests(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_partitions",
        signatures: "iceberg_partitions(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_diff",
        signatures: "iceberg_diff(target VARCHAR, from_version BIGINT, to_version BIGINT)",
    },
    TableFunctionSignature {
        name: "range",
        signatures: "range(stop) | range(start, stop [, step])",
    },
    TableFunctionSignature {
        name: "generate_series",
        signatures: "generate_series(stop) | generate_series(start, stop [, step])",
    },
    TableFunctionSignature {
        name: "sample",
        signatures: "sample(dataset VARCHAR, table VARCHAR)",
    },
    TableFunctionSignature {
        name: "sample_datasets",
        signatures: "sample_datasets()",
    },
    TableFunctionSignature {
        name: "sample_queries",
        signatures: "sample_queries(dataset VARCHAR)",
    },
];
