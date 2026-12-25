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

//! Column payload encodings and compression options for `.goose` files.

use exn::Result;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::FlatVector;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::IoError;

/// Zstd level for `zstd` pages when the column does not request `zstd(N)`.
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

/// Page codec requested by a `COMPRESSION` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnCodec {
    Uncompressed,
    Lz4,
    Snappy,
    Zstd { level: i32 },
}

/// Per-column `COMPRESSION` option. `Auto` lets each page writer choose its default codec.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CodecChoice {
    #[default]
    Auto,
    Explicit(ColumnCodec),
}

impl CodecChoice {
    pub fn parse(option: Option<&str>) -> Result<Self, IoError> {
        let Some(name) = option.map(|s| s.trim().to_ascii_lowercase()) else {
            return Ok(Self::Auto);
        };
        let choice = match name.as_str() {
            "auto" => return Ok(Self::Auto),
            "uncompressed" | "none" => ColumnCodec::Uncompressed,
            "lz4" => ColumnCodec::Lz4,
            "snappy" => ColumnCodec::Snappy,
            "zstd" => ColumnCodec::Zstd {
                level: DEFAULT_ZSTD_LEVEL,
            },
            _ => {
                let level = name
                    .strip_prefix("zstd(")
                    .and_then(|s| s.strip_suffix(')'))
                    .and_then(|s| s.parse::<i32>().ok())
                    .ok_or_else(|| {
                        IoError::invalid_sql(format!("Unknown Goose compression '{name}'"))
                    })?;
                if !(1..=22).contains(&level) {
                    exn::bail!(IoError::invalid_sql(
                        "Goose Zstd level must be between 1 and 22"
                    ));
                }
                ColumnCodec::Zstd { level }
            }
        };
        Ok(Self::Explicit(choice))
    }
}

/// Per-column `ENCODING` option. `Auto` lets the writer pick a page encoding by sampling;
/// every other choice requests one `PageEncoding` for the column's non-constant pages.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EncodingChoice {
    #[default]
    Auto,
    Plain,
    Frame,
    Dictionary,
    ForBitPack,
    DeltaBitPack,
    Rle,
    ByteStreamSplit,
}

impl EncodingChoice {
    pub fn parse(option: Option<&str>) -> Result<Self, IoError> {
        let name = option.unwrap_or("auto").trim().to_ascii_lowercase();
        Ok(match name.as_str() {
            "auto" => Self::Auto,
            "plain" => Self::Plain,
            "frame" => Self::Frame,
            "dictionary" => Self::Dictionary,
            "for" => Self::ForBitPack,
            "delta" => Self::DeltaBitPack,
            "rle" => Self::Rle,
            "byte_stream_split" => Self::ByteStreamSplit,
            _ => exn::bail!(IoError::invalid_sql(format!(
                "Unknown Goose encoding '{name}'"
            ))),
        })
    }

    /// Whether the paged writer encodes `ty` with this choice. The integer encodings apply to
    /// types stored as physical `Int64`: narrow integers, dates, timestamps and narrow decimals.
    /// Frame-of-reference also covers `UInt64`. `ByteStreamSplit` applies to every fixed-width
    /// numeric type.
    pub fn compatible(self, ty: &DataType) -> bool {
        let int64_backed = matches!(
            ty,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::Date32
                | DataType::TimestampMicros
        ) || matches!(ty, DataType::Decimal(p, _) if *p <= 18);
        match self {
            Self::Auto | Self::Plain | Self::Frame => true,
            Self::Dictionary => *ty != DataType::Null,
            Self::DeltaBitPack | Self::Rle => int64_backed,
            Self::ForBitPack => int64_backed || *ty == DataType::UInt64,
            Self::ByteStreamSplit => {
                int64_backed
                    || matches!(
                        ty,
                        DataType::UInt64
                            | DataType::Float32
                            | DataType::Float64
                            | DataType::Decimal(..)
                    )
            }
        }
    }
}

pub(crate) fn fixed_bytes(ty: &DataType, rows: usize) -> usize {
    match ty {
        DataType::Null => 0,
        DataType::Boolean => rows.div_ceil(8),
        DataType::Int32 | DataType::Date32 | DataType::Float32 => rows.saturating_mul(4),
        DataType::Int64 | DataType::TimestampMicros | DataType::Float64 | DataType::Variant => {
            rows.saturating_mul(8)
        }
        DataType::Decimal(_, _) | DataType::Utf8 | DataType::Binary => rows.saturating_mul(16),
        _ => rows.saturating_mul(ty.nominal_byte_width()),
    }
}

fn scalar_payload(value: &ScalarValue) -> usize {
    match value {
        ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => s.len(),
        ScalarValue::Binary(b) if b.len() > StringView::INLINE_MAX => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

pub(crate) fn lane_payload(vector: &Vector, row: usize) -> usize {
    match vector.decoded_row(row) {
        None => 0,
        Some(goose_vector::DecodedRow::Constant(v)) => scalar_payload(v),
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i)) => {
            if views[i].is_inline() {
                0
            } else {
                views[i].len as usize
            }
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Binary { views, .. }, i)) => {
            let view = views[i].0;
            if view.is_inline() {
                0
            } else {
                view.len as usize
            }
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, .. }, i)) => {
            slices[i].len as usize
        }
        Some(goose_vector::DecodedRow::Flat(_, _)) => 0,
    }
}
