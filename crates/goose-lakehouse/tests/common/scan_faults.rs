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

use std::path::Path;
use std::sync::Arc;

use goose_io::BoxFuture;
use goose_io::Bytes;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::OpenDalObjectStore;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::sample_bits;
use goose_lakehouse::GooseFile;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version;
use goose_vector::RowVector;
use goose_vector::Vector;
use parking_lot::Mutex;

#[derive(Clone, Copy, Debug)]
pub enum Fault {
    Transient,
    Short,
}

// Both test binaries exercise the same one-shot fault on the first data GET.
// The I/O target supplies the OpenDAL transport, the SQL target the store response.
#[derive(Default)]
pub struct Store {
    inner: OpenDalObjectStore,
    pub trigger: Mutex<Option<Fault>>,
}

impl ObjectStore for Store {
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        self.inner.file_len(key)
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let bytes = self.inner.get_range(key, start, len).await?;
            // Exclude manifest and footer reads, even when Iceberg defers planning.
            let fault = if len > 64 * 1024 {
                self.trigger.lock().take()
            } else {
                None
            };
            super::respond(key, bytes, fault).await
        })
    }
}

pub const ROWS: usize = 16_384;

pub fn values() -> impl Iterator<Item = i64> {
    (0..ROWS).map(|i| sample_bits(42 + i as u64) as i64)
}

// High entropy keeps the data column outside the Parquet footer tail read.
pub fn sources(dir: &Path, store: Arc<dyn ObjectStore>) -> [Arc<dyn TableSource>; 3] {
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let values = values().map(ScalarValue::Int64).collect::<Vec<_>>();
    let data = [RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap()];
    let parquet = dir.join("p.parquet");
    let native = dir.join("g.goose");
    let table = dir.join("ice");
    write_parquet_file(&parquet, &schema, &data, ROWS).unwrap();
    GooseFile::write_batches(
        &native,
        &schema,
        &data,
        Default::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    IcebergTableWriter::write_table(&table, &schema, &data, None, ROWS, &[]).unwrap();
    let (_, metadata) = find_latest_metadata_file_with_version(&table.join("metadata")).unwrap();
    [
        Arc::new(
            ParquetTableSource::open_with_object_store(
                "p",
                vec![parquet],
                store.clone(),
                Default::default(),
            )
            .unwrap(),
        ),
        Arc::new(
            GooseFile::open_with_store(native.to_str().unwrap(), store.clone())
                .unwrap()
                .open_table("g"),
        ),
        Arc::new(
            IcebergTableSource::open_with_store(
                "ice",
                metadata.to_str().unwrap(),
                None,
                store,
                Default::default(),
            )
            .unwrap(),
        ),
    ]
}
