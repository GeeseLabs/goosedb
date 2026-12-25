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

use goose_ir::Schema;
use goose_vector::RowVector;

pub struct PacedCountingSource {
    pub table: goose_io::MemoryTableSource,
    pub reads: std::sync::atomic::AtomicUsize,
    pub before_read: Box<dyn Fn() + Send + Sync>,
    pub estimated_bytes: Option<u64>,
}

impl goose_io::TableSource for PacedCountingSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        self.table.name()
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.estimated_bytes
            .or_else(|| self.table.estimated_size_bytes())
    }
    fn schema(&self) -> &Schema {
        self.table.schema()
    }
    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<goose_io::IoMorsel>, goose_io::ScanPlanStats), goose_io::IoError> {
        self.table.plan_morsels(req)
    }
    fn read_morsel(
        &self,
        morsel: &goose_io::IoMorsel,
        batch_rows: usize,
    ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        (self.before_read)();
        self.table.read_morsel(morsel, batch_rows)
    }
}
