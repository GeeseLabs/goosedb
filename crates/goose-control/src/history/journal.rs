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

use std::fs;
use std::fs::File;
use std::io;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;
use parking_lot::RwLock;

use crate::history::Entries;
use crate::history::QueryHistory;
use crate::history::QueryRecord;

impl QueryHistory {
    /// Recover a private, single-writer directory before accepting queries.
    pub fn open(dir: &Path, max_entries: usize) -> io::Result<Self> {
        Self::open_for_host(
            dir,
            max_entries,
            goose_ir::GlobalContext::builder_from_host().build(),
        )
    }

    /// Recover a private, single-writer directory bound to an explicit [`goose_ir::GlobalContext`].
    pub fn open_for_host(
        dir: &Path,
        max_entries: usize,
        global: Arc<goose_ir::GlobalContext>,
    ) -> io::Result<Self> {
        Self::open_with_global_and_ids(dir, max_entries, global, Arc::default())
    }

    pub(crate) fn open_with_global_and_ids(
        dir: &Path,
        max_entries: usize,
        global: Arc<goose_ir::GlobalContext>,
        ids: Arc<crate::jobs::JobIdGenerator>,
    ) -> io::Result<Self> {
        let dir = global.absolute_path(dir)?;
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&dir)?;
        if !dir.symlink_metadata()?.is_dir() {
            return Err(io::Error::other("Expected a query history directory"));
        }
        let owner = goose_lakehouse::sink::open_lock_file(&dir.join(".history.lock"))?;
        owner.try_lock().map_err(io::Error::other)?;
        let path = dir.join("queries.jsonl");
        if path.symlink_metadata().is_ok_and(|meta| !meta.is_file()) {
            return Err(io::Error::other("Expected a regular query history file"));
        }
        let file = open_file(&path, false)?;
        let mut history = Self::with_global_and_ids(max_entries, Arc::clone(&global), ids);
        let mut lines = 0;
        let mut repair = false;
        let mut reader = BufReader::new(&file);
        let mut line = Vec::new();
        while reader.read_until(b'\n', &mut line)? != 0 {
            lines += 1;
            match serde_json::from_slice::<QueryRecord>(&line) {
                Ok(record) => history.record(record),
                Err(_) if reader.fill_buf()?.is_empty() => {
                    repair = true;
                    log::warn!("Skipping torn query history line {lines}");
                }
                Err(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Invalid query history line {lines}"),
                    ));
                }
            }
            repair |= !line.ends_with(b"\n");
            line.clear();
        }
        let mut log = Log {
            _owner: owner,
            path,
            file: Some(file),
            lines,
            limit: history.max_entries.saturating_mul(2),
            repair,
        };
        // Repair the tail before any append can join it to a new record.
        log.flush(&history.entries)?;
        if let Some(last) = history.entries.lock().back() {
            history.ids.resume_after(&last.record.query_id);
            crate::jobs::resume_after(&last.record.query_id);
        }
        history.writer = Some(Arc::new(Writer {
            global: RwLock::new(global),
            queued: AtomicBool::new(false),
            log: Mutex::new(Some(log)),
        }));
        Ok(history)
    }
}

fn open_file(path: &Path, fresh: bool) -> io::Result<File> {
    let mut options = File::options();
    options
        .read(true)
        .append(true)
        .create(true)
        .create_new(fresh);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    options.open(path)
}

pub(crate) struct Writer {
    global: RwLock<Arc<goose_ir::GlobalContext>>,
    queued: AtomicBool,
    log: Mutex<Option<Log>>,
}

impl Writer {
    pub(crate) fn set_global_context(&self, global: Arc<goose_ir::GlobalContext>) {
        *self.global.write() = global;
    }

    // The ring itself is the bounded queue. At most one follow-up flush can
    // wait behind an active write, even if storage stalls.
    pub(crate) fn schedule(self: &Arc<Self>, entries: &Entries) {
        if self.queued.swap(true, Ordering::AcqRel) {
            return;
        }
        let global = Arc::clone(&self.global.read());
        let writer = self.clone();
        let entries = entries.clone();
        let runtime = goose_io::io_runtime_for_host(&global);
        let _guard = runtime.enter();
        drop(crate::spawn_blocking(&global, move || {
            let mut guard = writer.log.lock();
            writer.queued.store(false, Ordering::Release);
            if let Some(log) = guard.as_mut() {
                log.persist(&entries);
            }
        }));
    }
}

impl Drop for QueryHistory {
    fn drop(&mut self) {
        // Wait for an active write and take over any queued work, including
        // when the runtime is already shutting down.
        if let Some(writer) = &self.writer
            && let Some(mut log) = writer.log.lock().take()
        {
            log.persist(&self.entries);
        }
    }
}

struct Log {
    _owner: File,
    path: PathBuf,
    file: Option<File>,
    lines: usize,
    limit: usize,
    repair: bool,
}

impl Log {
    fn persist(&mut self, entries: &Entries) {
        if let Err(e) = self.flush(entries) {
            // A partial append needs a fresh snapshot before the next write.
            self.repair = true;
            log::warn!("Cannot save query history: {e}");
        }
    }

    fn flush(&mut self, entries: &Entries) -> io::Result<()> {
        let mut ring = entries.lock();
        let pending = ring.iter().filter(|e| e.pending).count();
        let compact = self.repair || self.lines.saturating_add(pending) > self.limit;
        if !compact && pending == 0 {
            return Ok(());
        }
        let batch: Vec<_> = ring
            .iter_mut()
            .filter(|e| compact || e.pending)
            .map(|e| {
                e.pending = false;
                e.record.clone()
            })
            .collect();
        drop(ring);

        if compact {
            let tmp = self.path.with_extension("jsonl.tmp");
            if tmp.try_exists()? {
                fs::remove_file(&tmp)?;
            }
            let mut file = open_file(&tmp, true)?;
            if let Err(e) = write_batch(&mut file, &batch).and_then(|()| file.sync_all()) {
                drop(file);
                let _ = fs::remove_file(&tmp);
                return Err(e);
            }
            #[cfg(not(unix))]
            {
                drop(file);
                self.file = None;
            }
            if let Err(e) = fs::rename(&tmp, &self.path) {
                let _ = fs::remove_file(&tmp);
                return Err(e);
            }
            #[cfg(unix)]
            {
                self.file = Some(file);
                File::open(self.path.parent().unwrap())?.sync_all()?;
            }
            #[cfg(not(unix))]
            {
                self.file = Some(open_file(&self.path, false)?);
            }
            self.lines = batch.len();
            self.repair = false;
        } else {
            let file = match &mut self.file {
                Some(file) => file,
                None => self.file.insert(open_file(&self.path, false)?),
            };
            write_batch(file, &batch)?;
            self.lines += batch.len();
        }
        Ok(())
    }
}

fn write_batch(file: &mut File, batch: &[Arc<QueryRecord>]) -> io::Result<()> {
    let mut line = Vec::new();
    for record in batch {
        let value = crate::history::redaction::for_disk(record)?;
        line.clear();
        serde_json::to_writer(&mut line, &value)?;
        line.push(b'\n');
        file.write_all(&line)?;
    }
    file.sync_data()
}
