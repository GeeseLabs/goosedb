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

use crate::FormatError;
use crate::schema::GooseField;
use crate::schema::GooseLogicalType;
use crate::schema::PhysicalType;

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
    pub fn parse(option: Option<&str>) -> Result<Self, FormatError> {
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
                        FormatError::invalid_input(format!("Unknown Goose compression '{name}'"))
                    })?;
                if !(1..=22).contains(&level) {
                    exn::bail!(FormatError::invalid_input(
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
    Dictionary,
    ForBitPack,
    DeltaBitPack,
    Rle,
    ByteStreamSplit,
}

impl EncodingChoice {
    pub fn parse(option: Option<&str>) -> Result<Self, FormatError> {
        let name = option.unwrap_or("auto").trim().to_ascii_lowercase();
        Ok(match name.as_str() {
            "auto" => Self::Auto,
            "plain" => Self::Plain,
            "dictionary" => Self::Dictionary,
            "for" => Self::ForBitPack,
            "delta" => Self::DeltaBitPack,
            "rle" => Self::Rle,
            "byte_stream_split" => Self::ByteStreamSplit,
            _ => exn::bail!(FormatError::invalid_input(format!(
                "Unknown Goose encoding '{name}'"
            ))),
        })
    }

    /// Whether the paged writer encodes `field` with this choice. The integer encodings apply to
    /// types stored as physical `Int64`: narrow integers, dates, timestamps and narrow decimals.
    /// Frame-of-reference also covers `UInt64`. `ByteStreamSplit` applies to every fixed-width
    /// numeric type.
    pub fn compatible(self, field: &GooseField) -> bool {
        let is_plain_or_ext = matches!(
            field.logical_type,
            GooseLogicalType::None | GooseLogicalType::Extension { .. }
        );
        let is_null = is_plain_or_ext && field.physical_type == PhysicalType::Null;
        let is_variant = matches!(field.logical_type, GooseLogicalType::Variant);
        let is_uint64 = (is_plain_or_ext && field.physical_type == PhysicalType::UInt64)
            || matches!(
                field.logical_type,
                GooseLogicalType::Int {
                    bit_width: 64,
                    is_signed: false
                }
            );
        let is_float = matches!(field.logical_type, GooseLogicalType::Float { .. })
            || (is_plain_or_ext && field.physical_type == PhysicalType::Float64);
        let is_decimal = matches!(field.logical_type, GooseLogicalType::Decimal { .. });
        let int64_backed = field.is_int64_backed();
        match self {
            Self::Auto | Self::Plain => true,
            Self::Dictionary => !(is_null || is_variant),
            Self::DeltaBitPack | Self::Rle => int64_backed,
            Self::ForBitPack => int64_backed || is_uint64,
            Self::ByteStreamSplit => int64_backed || is_uint64 || is_float || is_decimal,
        }
    }
}
