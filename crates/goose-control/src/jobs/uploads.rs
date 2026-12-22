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

use std::fs::File;
use std::io::Read;
use std::path::Path;

use goose_io::StreamingParquetWriter;
use goose_io::TableSource;

use super::*;

#[derive(Default)]
pub(crate) struct Uploads {
    entries: Mutex<HashMap<String, Arc<Upload>>>,
    directory: Option<PathBuf>,
    directory_lock: Option<Arc<File>>,
}

pub(crate) struct Upload {
    tenant: String,
    subject: String,
    pub expires: u64,
    data: Data,
}

enum Data {
    Memory(String, bytes::Bytes),
    Scratch {
        path: PathBuf,
        // Keep the directory lock alive until the staged file is removed.
        _directory_lock: Option<Arc<File>>,
    },
    Shared(Arc<goose_io::OpenDalObjectStore>, String),
}

// A DELETE or expiry removes the handle immediately. Active jobs pin the data.
impl Drop for Data {
    fn drop(&mut self) {
        match self {
            Self::Scratch { path, .. } => {
                let _ = std::fs::remove_file(path);
            }
            Self::Shared(store, key) => store.discard_upload(key.clone()),
            Self::Memory(..) => {}
        }
    }
}

impl Uploads {
    pub fn new(scratch_dir: Option<&Path>) -> exn::Result<Self, ControlError> {
        let mut uploads = Self::default();
        if let Some(root) = scratch_dir {
            if root.as_os_str().is_empty() {
                exn::bail!(ControlError::invalid_sql(
                    "scratch directory must not be empty"
                ));
            }
            let path = std::path::absolute(root.join("uploads")).map_err(|e| {
                ControlError::internal(format!("Cannot resolve scratch directory: {e}"))
            })?;
            let io = |e: std::io::Error| {
                ControlError::internal(format!("Cannot initialize scratch uploads: {e}"))
            };
            if path.symlink_metadata().is_ok_and(|meta| !meta.is_dir()) {
                exn::bail!(ControlError::invalid_sql(
                    "Scratch uploads must be a directory"
                ));
            }
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(&path).map_err(io)?;
            let lock = goose_io::sink::open_lock_file(&path.join(".owner.lock")).map_err(io)?;
            lock.try_lock().map_err(|e| {
                ControlError::internal(format!("Cannot acquire scratch uploads directory: {e}"))
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
                    .map_err(io)?;
            }
            for entry in std::fs::read_dir(&path).map_err(io)? {
                let entry = entry.map_err(io)?;
                if entry.file_name() == ".owner.lock" {
                    continue;
                }
                if entry.file_type().map_err(io)?.is_dir() {
                    std::fs::remove_dir_all(entry.path()).map_err(io)?;
                } else {
                    std::fs::remove_file(entry.path()).map_err(io)?;
                }
            }
            uploads.directory_lock = Some(Arc::new(lock));
            uploads.directory = Some(path);
        }
        Ok(uploads)
    }

    pub fn prune(&self) {
        let now = now_epoch_ms();
        self.entries.lock().retain(|_, u| u.expires > now);
    }

    pub fn lookup(
        &self,
        control: &ControlPlane,
        id: &str,
    ) -> exn::Result<Arc<Upload>, ControlError> {
        self.entries
            .lock()
            .get(id)
            .filter(|u| {
                u.expires > now_epoch_ms()
                    && u.tenant == control.tenant().id()
                    && u.subject == control.principal.subject
            })
            .cloned()
            .ok_or_else(|| ControlError::not_found("Unknown upload").into())
    }

    pub fn delete(&self, control: &ControlPlane, id: &str) -> bool {
        self.lookup(control, id).is_ok() && self.entries.lock().remove(id).is_some()
    }

    pub fn publish(
        &self,
        id: String,
        upload: Upload,
        limit: usize,
    ) -> exn::Result<(), ControlError> {
        self.prune();
        let mut entries = self.entries.lock();
        if let Data::Memory(_, bytes) = &upload.data {
            let used: usize = entries
                .values()
                .map(|u| match &u.data {
                    Data::Memory(_, data) => data.len(),
                    _ => 0,
                })
                .sum();
            if used.saturating_add(bytes.len()) > limit {
                exn::bail!(ControlError::memory_limit_exceeded(
                    "Upload cache full. Delete unused uploads or configure scratch storage"
                ));
            }
        }
        entries.insert(id, Arc::new(upload));
        Ok(())
    }
}

impl JobManager {
    pub fn upload_limit(&self) -> u64 {
        let options = &self.options;
        if self.results.remote.is_some() || self.uploads.directory.is_some() {
            options.max_upload_bytes.unwrap_or(4 << 30)
        } else {
            options
                .max_upload_bytes
                .unwrap_or(options.max_inline_result_bytes as u64)
                .min(options.max_cached_result_bytes as u64)
        }
    }

    pub(crate) fn stage_upload(
        &self,
        control: &ControlPlane,
        id: &str,
        format: &str,
        mut input: impl Read,
    ) -> exn::Result<Upload, ControlError> {
        let ext = if format == "arrow" { "parquet" } else { format };
        let file = format!("{id}.{ext}");
        let mut data = if let Some(store) = &self.results.remote {
            Data::Shared(
                store.clone(),
                format!("{}/uploads/{file}", store.root_uri().expect("state root")),
            )
        } else if let Some(dir) = &self.uploads.directory {
            let path = dir.join(file);
            std::fs::File::create_new(&path)
                .map_err(|_| ControlError::internal("Cannot create upload"))?;
            Data::Scratch {
                path,
                _directory_lock: self.uploads.directory_lock.clone(),
            }
        } else {
            Data::Memory(ext.into(), bytes::Bytes::new())
        };
        let storage = |_| ControlError::internal("Cannot store upload");
        if format == "arrow" {
            let mut reader =
                goose_io::arrow_ipc::ArrowIpcStreamReader::with_batch_limit(&mut input, 128 << 20)
                    .map_err(ControlError::from_io)?;
            let schema = reader.schema();
            let mut writer = match &data {
                Data::Scratch { path, .. } => StreamingParquetWriter::new(path, schema, 4096),
                Data::Shared(store, uri) => {
                    StreamingParquetWriter::new_remote(store.clone(), uri.clone(), schema, 4096)
                }
                Data::Memory(..) => StreamingParquetWriter::new_in_memory(schema, 4096),
            }
            .map_err(storage)?;
            while let Some(batch) = reader.next_batch().map_err(ControlError::from_io)? {
                writer.write_batch(&batch).map_err(storage)?;
            }
            if input.read(&mut [0]).unwrap_or(1) != 0 {
                exn::bail!(ControlError::invalid_request("Invalid Arrow stream ending"));
            }
            if let Data::Memory(_, bytes) = &mut data {
                *bytes = writer.finish_to_bytes().map_err(storage)?.into();
            } else {
                writer.finish().map_err(storage)?;
            }
        } else {
            let io = |_| ControlError::internal("Cannot store upload");
            match &mut data {
                Data::Scratch { path, .. } => {
                    let mut dest = std::fs::File::create(path).map_err(io)?;
                    std::io::copy(&mut input, &mut dest).map_err(io)?;
                }
                Data::Shared(store, uri) => store.upload_from(uri, input).map_err(storage)?,
                Data::Memory(_, bytes) => {
                    let mut buf = Vec::new();
                    input.read_to_end(&mut buf).map_err(io)?;
                    *bytes = buf.into();
                }
            }
        }
        Ok(Upload {
            tenant: control.tenant().id().into(),
            subject: control.principal.subject.clone(),
            expires: now_epoch_ms().saturating_add(3_600_000),
            data,
        })
    }
}

impl Upload {
    pub(super) fn open(
        &self,
        alias: &str,
        options: &JobOptions,
    ) -> exn::Result<Arc<dyn TableSource>, ControlError> {
        let source: Arc<dyn TableSource> = match &self.data {
            Data::Shared(_, uri) => {
                return goose_io::open_any_location(
                    alias,
                    uri,
                    options.state_credentials.clone().unwrap_or_default(),
                )
                .map_err(ControlError::from_io);
            }
            Data::Scratch { path, .. } => {
                goose_io::open_any_location(alias, &path.to_string_lossy(), Default::default())
                    .map_err(ControlError::from_io)?
            }
            Data::Memory(format, bytes) => match format.as_str() {
                "parquet" => Arc::new(
                    goose_io::ParquetTableSource::from_bytes(alias, bytes.clone())
                        .map_err(ControlError::from_io)?,
                ),
                "goose" => Arc::new(
                    goose_io::GooseFile::from_bytes(
                        format!("memory://{alias}.goose"),
                        bytes.clone(),
                    )
                    .map_err(ControlError::from_io)?
                    .open_table(alias),
                ),
                _ => Arc::new(
                    goose_io::TextTableSource::open_input_bytes(
                        alias,
                        Arc::from(bytes.as_ref()),
                        goose_io::TextFormat::from_location(&format!("input.{format}")),
                        Default::default(),
                    )
                    .map_err(ControlError::from_io)?,
                ),
            },
        };
        Ok(Arc::new(LocalSource(source)))
    }
}

// Local upload paths and memory buffers are unavailable to workers.
struct LocalSource(Arc<dyn TableSource>);
impl TableSource for LocalSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        self.0.name()
    }
    fn schema(&self) -> &goose_ir::Schema {
        self.0.schema()
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.0.estimated_size_bytes()
    }
    fn supports_distributed_scan(&self) -> bool {
        false
    }
    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[goose_ir::Expr],
        size: usize,
    ) -> exn::Result<(Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats), goose_io::IoError>
    {
        self.0.plan_morsels(projection, filters, size)
    }
    fn open_morsel_cursor(
        &self,
        morsel: &goose_vector::IoMorsel,
        size: usize,
        window: usize,
    ) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, goose_io::IoError> {
        self.0.open_morsel_cursor(morsel, size, window)
    }
    fn read_morsel_streaming(
        &self,
        morsel: &goose_vector::IoMorsel,
        size: usize,
        window: usize,
        emit: &mut dyn FnMut(goose_vector::RowVector) -> exn::Result<bool, goose_io::IoError>,
    ) -> exn::Result<(), goose_io::IoError> {
        self.0.read_morsel_streaming(morsel, size, window, emit)
    }
    fn read_morsel(
        &self,
        morsel: &goose_vector::IoMorsel,
        size: usize,
    ) -> exn::Result<Vec<goose_vector::RowVector>, goose_io::IoError> {
        self.0.read_morsel(morsel, size)
    }
}
