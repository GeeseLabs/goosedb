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

use std::collections::HashMap;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::StreamingParquetWriter;
use goose_io::TableSource;
use parking_lot::Mutex;

use crate::jobs::*;

/// Incremental FIPS 180-4 SHA-256 hasher for streaming upload digests.
#[derive(Clone)]
pub struct StreamingSha256 {
    state: [u32; 8],
    buf: [u8; 64],
    buf_len: usize,
    total_bytes: u64,
}

impl Default for StreamingSha256 {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamingSha256 {
    const H0: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];

    const K: [u32; 64] = [
        0x428a_2f98,
        0x7137_4491,
        0xb5c0_fbcf,
        0xe9b5_dba5,
        0x3956_c25b,
        0x59f1_11f1,
        0x923f_82a4,
        0xab1c_5ed5,
        0xd807_aa98,
        0x1283_5b01,
        0x2431_85be,
        0x550c_7dc3,
        0x72be_5d74,
        0x80de_b1fe,
        0x9bdc_06a7,
        0xc19b_f174,
        0xe49b_69c1,
        0xefbe_4786,
        0x0fc1_9dc6,
        0x240c_a1cc,
        0x2de9_2c6f,
        0x4a74_84aa,
        0x5cb0_a9dc,
        0x76f9_88da,
        0x983e_5152,
        0xa831_c66d,
        0xb003_27c8,
        0xbf59_7fc7,
        0xc6e0_0bf3,
        0xd5a7_9147,
        0x06ca_6351,
        0x1429_2967,
        0x27b7_0a85,
        0x2e1b_2138,
        0x4d2c_6dfc,
        0x5338_0d13,
        0x650a_7354,
        0x766a_0abb,
        0x81c2_c92e,
        0x9272_2c85,
        0xa2bf_e8a1,
        0xa81a_664b,
        0xc24b_8b70,
        0xc76c_51a3,
        0xd192_e819,
        0xd699_0624,
        0xf40e_3585,
        0x106a_a070,
        0x19a4_c116,
        0x1e37_6c08,
        0x2748_774c,
        0x34b0_bcb5,
        0x391c_0cb3,
        0x4ed8_aa4a,
        0x5b9c_ca4f,
        0x682e_6ff3,
        0x748f_82ee,
        0x78a5_636f,
        0x84c8_7814,
        0x8cc7_0208,
        0x90be_fffa,
        0xa450_6ceb,
        0xbef9_a3f7,
        0xc671_78f2,
    ];

    pub const fn new() -> Self {
        Self {
            state: Self::H0,
            buf: [0; 64],
            buf_len: 0,
            total_bytes: 0,
        }
    }

    pub fn update(&mut self, mut input: &[u8]) {
        self.total_bytes = self.total_bytes.saturating_add(input.len() as u64);
        if self.buf_len > 0 {
            let take = input.len().min(64 - self.buf_len);
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&input[..take]);
            self.buf_len += take;
            input = &input[take..];
            if self.buf_len == 64 {
                let block = self.buf;
                Self::compress(&mut self.state, &block);
                self.buf_len = 0;
            }
        }
        while input.len() >= 64 {
            let (head, tail) = input.split_at(64);
            let mut block = [0u8; 64];
            block.copy_from_slice(head);
            Self::compress(&mut self.state, &block);
            input = tail;
        }
        if !input.is_empty() {
            self.buf[..input.len()].copy_from_slice(input);
            self.buf_len = input.len();
        }
    }

    pub fn finalize(mut self) -> [u8; 32] {
        let bit_len = self.total_bytes.wrapping_mul(8);
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;
        if self.buf_len > 56 {
            self.buf[self.buf_len..64].fill(0);
            let block = self.buf;
            Self::compress(&mut self.state, &block);
            self.buf.fill(0);
        } else {
            self.buf[self.buf_len..56].fill(0);
        }
        self.buf[56..64].copy_from_slice(&bit_len.to_be_bytes());
        let block = self.buf;
        Self::compress(&mut self.state, &block);
        let mut out = [0u8; 32];
        for (chunk, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(self.state) {
            *chunk = word.to_be_bytes();
        }
        out
    }

    pub fn finalize_hex(self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let digest = self.finalize();
        let mut hex = String::with_capacity(64);
        for byte in digest {
            hex.push(HEX[(byte >> 4) as usize] as char);
            hex.push(HEX[(byte & 0x0f) as usize] as char);
        }
        hex
    }

    pub fn hash_bytes(bytes: &[u8]) -> String {
        let mut hasher = Self::new();
        hasher.update(bytes);
        hasher.finalize_hex()
    }

    fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for (dst, &chunk) in w[..16].iter_mut().zip(block.as_chunks::<4>().0) {
            *dst = u32::from_be_bytes(chunk);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
        for (k, word) in Self::K.into_iter().zip(w) {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(k)
                .wrapping_add(word);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
        state[5] = state[5].wrapping_add(f);
        state[6] = state[6].wrapping_add(g);
        state[7] = state[7].wrapping_add(h);
    }
}

struct UploadDigest {
    id: String,
    tenant: String,
    subject: String,
    format: String,
    sha256: String,
}

#[derive(Default)]
pub(crate) struct Uploads {
    entries: Mutex<HashMap<String, Arc<Upload>>>,
    /// Content digests by upload ID, scoped to the owning tenant and subject. They outlive
    /// the data so a retry naming a released upload still matches its first submission.
    digests: Mutex<std::collections::VecDeque<UploadDigest>>,
    directory: Option<PathBuf>,
    directory_lock: Option<Arc<File>>,
}

pub(crate) struct Upload {
    tenant: String,
    subject: String,
    format: String,
    pub expires: u64,
    pub sha256: String,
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
            let (path, lock) = crate::jobs::scratch::prepare_owned_scratch_dir(root, "uploads")?;
            uploads.directory_lock = Some(lock);
            uploads.directory = Some(path);
        }
        Ok(uploads)
    }

    pub fn prune(&self, host: &goose_ir::GlobalContext) {
        let now = crate::history::now_epoch_ms_for_host(host);
        self.entries.lock().retain(|_, u| u.expires > now);
    }

    pub fn lookup(
        &self,
        control: &ControlPlane,
        id: &str,
    ) -> exn::Result<Arc<Upload>, ControlError> {
        let now = crate::history::now_epoch_ms_for_host(&control.global);
        self.entries
            .lock()
            .get(id)
            .filter(|u| {
                u.expires > now
                    && u.tenant == control.tenant().id()
                    && u.subject == control.principal.subject
            })
            .cloned()
            .ok_or_else(|| ControlError::not_found("Unknown upload").into())
    }

    /// The request's inputs with each staged upload named by its content, so that uploading
    /// the same bytes again does not make a retry a different request.
    pub fn by_content(
        &self,
        control: &ControlPlane,
        inputs: &std::collections::BTreeMap<String, String>,
    ) -> exn::Result<std::collections::BTreeMap<String, String>, ControlError> {
        let resolve = |(alias, input): (&String, &String)| {
            let Some(id) = input.strip_prefix("upload:") else {
                return Ok((alias.clone(), input.clone()));
            };
            let released = || {
                let tenant_tag = control.tenant();
                let tenant = tenant_tag.id();
                let subject = control.principal.subject.as_str();
                let digests = self.digests.lock();
                digests
                    .iter()
                    .find(|entry| {
                        entry.id == id && entry.tenant == tenant && entry.subject == subject
                    })
                    .map(|entry| (entry.format.clone(), entry.sha256.clone()))
            };
            let (format, digest) = match self.lookup(control, id) {
                Ok(upload) => (upload.format.clone(), upload.sha256.clone()),
                Err(unknown) => released().ok_or(unknown)?,
            };
            Ok((alias.clone(), format!("upload:{format}:sha256:{digest}")))
        };
        inputs.iter().map(resolve).collect()
    }

    pub fn delete(&self, control: &ControlPlane, id: &str) -> bool {
        self.lookup(control, id).is_ok() && self.entries.lock().remove(id).is_some()
    }

    pub fn publish(
        &self,
        host: &goose_ir::GlobalContext,
        id: String,
        upload: Upload,
        limit: usize,
    ) -> exn::Result<(), ControlError> {
        self.prune(host);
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
        const MAX_DIGESTS: usize = 4096;
        let mut digests = self.digests.lock();
        if digests.len() >= MAX_DIGESTS {
            digests.pop_front();
        }
        digests.push_back(UploadDigest {
            id: id.clone(),
            tenant: upload.tenant.clone(),
            subject: upload.subject.clone(),
            format: upload.format.clone(),
            sha256: upload.sha256.clone(),
        });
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
        let logical_format = match format.trim().to_ascii_lowercase().as_str() {
            "json" | "ndjson" | "jsonl" => "jsonl".to_owned(),
            "parq" | "pq" | "parquet" => "parquet".to_owned(),
            other => other.to_owned(),
        };
        Ok(Upload {
            tenant: control.tenant().id().into(),
            subject: control.principal.subject.clone(),
            format: logical_format,
            expires: crate::history::now_epoch_ms_for_host(&control.global)
                .saturating_add(3_600_000),
            sha256: String::new(),
            data,
        })
    }
}

impl Upload {
    pub(crate) fn open(
        &self,
        host: &goose_ir::GlobalContext,
        alias: &str,
        options: &JobOptions,
    ) -> exn::Result<Arc<dyn TableSource>, ControlError> {
        let source: Arc<dyn TableSource> = match &self.data {
            Data::Shared(_, uri) => {
                return goose_lakehouse::open_any_location_for_host(
                    host,
                    alias,
                    uri,
                    options.state_credentials.clone().unwrap_or_default(),
                )
                .map_err(ControlError::from_io);
            }
            Data::Scratch { path, .. } => goose_lakehouse::open_any_location_for_host(
                host,
                alias,
                &path.to_string_lossy(),
                Default::default(),
            )
            .map_err(ControlError::from_io)?,
            Data::Memory(format, bytes) => match format.as_str() {
                "parquet" => Arc::new(
                    goose_io::ParquetTableSource::from_bytes(alias, bytes.clone())
                        .map_err(ControlError::from_io)?,
                ),
                "goose" => Arc::new(
                    goose_lakehouse::GooseFile::from_bytes(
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
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats), goose_io::IoError>
    {
        self.0.plan_morsels(req)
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
