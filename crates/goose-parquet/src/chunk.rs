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
use std::io::Cursor;
use std::sync::Arc;

use bytes::Bytes;
use goose_vector::IoError;
use parquet::errors::ParquetError;
use parquet::errors::Result as ParquetResult;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub len: usize,
}

impl ByteRange {
    #[inline]
    pub const fn new(start: u64, len: usize) -> Self {
        Self { start, len }
    }

    #[inline]
    pub fn end(&self) -> Option<u64> {
        self.start.checked_add(self.len as u64)
    }
    pub fn checked_end(self) -> exn::Result<u64, IoError> {
        Ok(self.end().ok_or_else(|| {
            IoError::overflow(format!(
                "ByteRange overflow: start={} len={}",
                self.start, self.len
            ))
        })?)
    }
}

/// In-memory view over a single Parquet column chunk.
/// Allows `SerializedPageReader` to parse page headers and read compressed pages with zero I/O
/// syscalls.
#[derive(Clone, Debug)]
pub struct ColumnChunkSlice {
    data: Bytes,
    base_offset: u64,
    file_len: u64,
    indexed_rows: Option<Arc<[std::ops::Range<usize>]>>,
}

impl ColumnChunkSlice {
    #[inline]
    pub fn from_bytes(data: Bytes, base_offset: u64, file_len: u64) -> Self {
        Self {
            data,
            base_offset,
            file_len,
            indexed_rows: None,
        }
    }

    pub fn with_indexed_rows(mut self, rows: Vec<std::ops::Range<usize>>) -> Self {
        self.indexed_rows = Some(rows.into());
        self
    }

    pub fn indexed_rows(&self) -> Option<&[std::ops::Range<usize>]> {
        self.indexed_rows.as_deref()
    }

    #[inline]
    pub fn data(&self) -> &Bytes {
        &self.data
    }

    #[inline]
    pub fn base_offset(&self) -> u64 {
        self.base_offset
    }
}

impl Length for ColumnChunkSlice {
    fn len(&self) -> u64 {
        self.file_len
    }
}

impl ChunkReader for ColumnChunkSlice {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        let rel = usize::try_from(start.saturating_sub(self.base_offset))
            .map_err(|_| ParquetError::General("ColumnChunkSlice offset overflow".into()))?;
        if start < self.base_offset || rel > self.data.len() {
            return Err(ParquetError::EOF(format!(
                "ColumnChunkSlice read offset {start} out of range [{}..{})",
                self.base_offset,
                self.base_offset + self.data.len() as u64
            )));
        }
        Ok(Cursor::new(self.data.slice(rel..)))
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let rel = usize::try_from(start.saturating_sub(self.base_offset))
            .map_err(|_| ParquetError::General("ColumnChunkSlice offset overflow".into()))?;
        let end = rel
            .checked_add(length)
            .ok_or_else(|| ParquetError::General("ColumnChunkSlice length overflow".into()))?;
        if start < self.base_offset || end > self.data.len() {
            return Err(ParquetError::EOF(format!(
                "ColumnChunkSlice bytes [{start}..+{length}) out of range [{}..{})",
                self.base_offset,
                self.base_offset + self.data.len() as u64
            )));
        }
        Ok(self.data.slice(rel..end))
    }
}

/// Reads exactly one range, keeping its original offset in the file.
pub trait ChunkRangeReader {
    fn read_column_chunk(&self, start: u64, len: usize) -> exn::Result<ColumnChunkSlice, IoError>;
}

/// Zero-copy ranges over an immutable in-memory file.
pub struct BytesChunkReader(Bytes);

impl BytesChunkReader {
    pub fn new(bytes: Bytes) -> Self {
        Self(bytes)
    }
}

impl Length for BytesChunkReader {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }
}

impl ChunkRangeReader for BytesChunkReader {
    fn read_column_chunk(&self, start: u64, len: usize) -> exn::Result<ColumnChunkSlice, IoError> {
        let end = ByteRange::new(start, len).checked_end()?;
        if end > self.len() {
            exn::bail!(IoError::data_corruption(
                "Parquet range exceeds buffer length"
            ));
        }
        Ok(ColumnChunkSlice::from_bytes(
            self.0.slice(start as usize..end as usize),
            start,
            self.len(),
        ))
    }
}

/// Serializes access to the file cursor. The file must remain unchanged during the scan.
pub struct FileChunkReader {
    file: parking_lot::Mutex<File>,
    len: u64,
}

impl FileChunkReader {
    pub fn new(file: File) -> exn::Result<Self, IoError> {
        let len = file
            .metadata()
            .map_err(|e| IoError::transport(format!("Parquet file metadata: {e}")))?
            .len();
        Ok(Self {
            file: parking_lot::Mutex::new(file),
            len,
        })
    }
}

impl Length for FileChunkReader {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkRangeReader for FileChunkReader {
    fn read_column_chunk(&self, start: u64, len: usize) -> exn::Result<ColumnChunkSlice, IoError> {
        use std::io::Read;
        use std::io::Seek;
        use std::io::SeekFrom;
        if ByteRange::new(start, len).checked_end()? > self.len {
            exn::bail!(IoError::data_corruption(
                "Parquet range exceeds file length"
            ));
        }
        let mut bytes = vec![0; len];
        let mut file = self.file.lock();
        file.seek(SeekFrom::Start(start))
            .and_then(|_| file.read_exact(&mut bytes))
            .map_err(|e| {
                let message = format!("Parquet read at {start} ({len} bytes): {e}");
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    IoError::data_corruption(message)
                } else {
                    IoError::transport(message)
                }
            })?;
        Ok(ColumnChunkSlice::from_bytes(bytes.into(), start, self.len))
    }
}

/// Give the nested reader independent streams over the same range source.
pub(crate) struct RangeSource<R>(pub Arc<R>);

impl<R> Clone for RangeSource<R> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<R: Length> Length for RangeSource<R> {
    fn len(&self) -> u64 {
        self.0.len()
    }
}

pub(crate) struct RangeStream<R> {
    source: RangeSource<R>,
    offset: u64,
}

impl<R: ChunkRangeReader + Length> std::io::Read for RangeStream<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let remaining = self.source.len().saturating_sub(self.offset);
        let len = remaining.min(buf.len() as u64) as usize;
        if len == 0 {
            return Ok(0);
        }
        let chunk = self
            .source
            .0
            .read_column_chunk(self.offset, len)
            .map_err(|e| std::io::Error::other((*e).clone()))?;
        let data = chunk
            .get_bytes(self.offset, len)
            .map_err(std::io::Error::other)?;
        buf[..len].copy_from_slice(&data);
        self.offset += len as u64;
        Ok(len)
    }
}

impl<R: ChunkRangeReader + Length + Send + Sync> ChunkReader for RangeSource<R> {
    type T = std::io::BufReader<RangeStream<R>>;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        Ok(std::io::BufReader::new(RangeStream {
            source: self.clone(),
            offset: start,
        }))
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        self.0
            .read_column_chunk(start, length)
            .map_err(|e| ParquetError::External(Box::new((*e).clone())))?
            .get_bytes(start, length)
    }
}
