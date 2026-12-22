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

//! Runtime-typed column appenders for decoded fields and execution buffers.

use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::BinaryViewBuilder;
use crate::FlatVector;
use crate::MutableBitmap;
use crate::MutableBuffer;
use crate::StringViewBuilder;
use crate::VariantVectorBuilder;
use crate::Vector;
use crate::VectorError;

pub struct ColumnBuilder {
    storage: Storage,
    // Fixed-width columns allocate validity only on the first null.
    valid: Option<MutableBitmap>,
    len: usize,
}

/// Random-access fixed-width columns share the append builder's physical buffers
/// and lazy validity bitmap. A word holds the low-order bytes of one native value.
pub struct FixedColumnBuilder(ColumnBuilder);

macro_rules! columns {
    ($( $kind:ident($ty:ty) ),+) => {
        enum Storage {
            Null,
            Boolean(MutableBitmap),
            $(
                $kind(MutableBuffer<$ty>),
            )+
            Decimal(MutableBuffer<i128>, u8, i8),
            Utf8(StringViewBuilder),
            Binary(BinaryViewBuilder),
            Variant(VariantVectorBuilder),
        }

        /// Native slices for comparing batches of fixed-width values.
        pub enum FixedColumnRef<'a> {
            Null,
            Boolean(&'a MutableBitmap),
            $( $kind(&'a [$ty]), )+
            Decimal(&'a [i128]),
        }

        impl FixedColumnBuilder {
            pub fn with_capacity(dt: &DataType, cap: usize) -> Option<Self> {
                (!matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant))
                    .then(|| Self(ColumnBuilder::with_capacity(dt, cap)))
            }

            pub fn truncate(&mut self, len: usize) {
                self.0.truncate(len);
            }

            pub fn finish(self) -> Vector {
                self.0.finish()
            }

            pub fn allocated_bytes(&self) -> usize {
                self.0.allocated_bytes()
            }

            #[inline]
            pub fn view(&self) -> (FixedColumnRef<'_>, Option<&MutableBitmap>) {
                let values = match &self.0.storage {
                    Storage::Null => FixedColumnRef::Null,
                    Storage::Boolean(v) => FixedColumnRef::Boolean(v),
                    $( Storage::$kind(v) => FixedColumnRef::$kind(v.as_slice()), )+
                    Storage::Decimal(v, ..) => FixedColumnRef::Decimal(v.as_slice()),
                    _ => unreachable!("fixed-width column"),
                };
                (values, self.0.valid.as_ref())
            }

            pub fn has_null(&self) -> bool {
                self.0.valid.is_some() || matches!(self.0.storage, Storage::Null)
            }

            pub fn reserve(&mut self, extra: usize) {
                match &mut self.0.storage {
                    $( Storage::$kind(values) => values.reserve(extra), )+
                    Storage::Decimal(values, ..) => values.reserve(extra),
                    _ => {}
                }
            }

            #[inline]
            pub fn word(&self, row: usize) -> Option<u128> {
                if self.0.valid.as_ref().is_some_and(|valid| !valid.is_set(row)) {
                    return None;
                }
                Some(match &self.0.storage {
                    Storage::Null => return None,
                    Storage::Boolean(values) => u128::from(values.is_set(row)),
                    $(
                        Storage::$kind(values) => {
                            let mut bytes = [0u8; 16];
                            bytes[..size_of::<$ty>()].copy_from_slice(&values.as_slice()[row].to_le_bytes());
                            u128::from_le_bytes(bytes)
                        }
                    )+
                    Storage::Decimal(values, ..) => values.as_slice()[row] as u128,
                    _ => unreachable!("fixed-width column"),
                })
            }

            #[inline]
            pub fn push(&mut self, word: Option<u128>) {
                let Some(word) = word else {
                    self.0.append_null();
                    return;
                };
                let bytes = word.to_le_bytes();
                match &mut self.0.storage {
                    Storage::Boolean(values) => values.push(word != 0),
                    $(
                        Storage::$kind(values) => {
                            let raw = bytes[..size_of::<$ty>()].try_into().expect("type fits a word");
                            values.push(<$ty>::from_le_bytes(raw));
                        }
                    )+
                    Storage::Decimal(values, ..) => values.push(word as i128),
                    Storage::Null => {}
                    _ => unreachable!("fixed-width column"),
                }
                self.0.appended();
            }

            pub fn extend_words(&mut self, words: impl ExactSizeIterator<Item = Option<u128>>) {
                self.reserve(words.len());
                macro_rules! extend {
                    ($values:expr, $decode:expr) => {{
                        for word in words {
                            if word.is_none() && self.0.valid.is_none() {
                                self.0.valid = Some(MutableBitmap::new_all_set(self.0.len));
                            }
                            if let Some(valid) = &mut self.0.valid {
                                valid.push(word.is_some());
                            }
                            $values.push(($decode)(word.unwrap_or_default()));
                            self.0.len += 1;
                        }
                    }};
                }
                match &mut self.0.storage {
                    Storage::Boolean(values) => extend!(values, |v| v != 0),
                    $(
                        Storage::$kind(values) => extend!(values, |v: u128| {
                            let bytes = v.to_le_bytes();
                            <$ty>::from_le_bytes(bytes[..size_of::<$ty>()].try_into().expect("type fits a word"))
                        }),
                    )+
                    Storage::Decimal(values, ..) => extend!(values, |v| v as i128),
                    Storage::Null => self.0.len += words.len(),
                    _ => unreachable!("fixed-width column"),
                }
            }

            pub fn slice(&self, start: usize, len: usize) -> Vector {
                let range = start..start + len;
                let bitmap = |source: &MutableBitmap| {
                    let mut result = MutableBitmap::with_capacity(len);
                    for row in range.clone() {
                        result.push(source.is_set(row));
                    }
                    result.freeze()
                };
                let nulls = self.0.valid.as_ref().map(bitmap);
                Vector::Flat(match &self.0.storage {
                    Storage::Null => return Vector::new_null(DataType::Null, len),
                    Storage::Boolean(values) => FlatVector::Boolean {
                        values: bitmap(values),
                        nulls,
                        len,
                    },
                    $(
                        Storage::$kind(values) => FlatVector::$kind {
                            values: crate::AlignedBuffer::from_slice(&values.as_slice()[range]),
                            nulls,
                        },
                    )+
                    Storage::Decimal(values, precision, scale) => FlatVector::Decimal128 {
                        values: crate::AlignedBuffer::from_slice(&values.as_slice()[range]),
                        nulls,
                        precision: *precision,
                        scale: *scale,
                    },
                    _ => unreachable!("fixed-width column"),
                })
            }
        }

        impl ColumnBuilder {
            pub fn with_capacity(dt: &DataType, cap: usize) -> Self {
                Self::with_byte_capacity(dt, cap, cap.saturating_mul(16))
            }

            pub(crate) fn with_byte_capacity(dt: &DataType, cap: usize, bytes: usize) -> Self {
                let storage = match dt {
                    DataType::Null => Storage::Null,
                    DataType::Boolean => Storage::Boolean(MutableBitmap::with_capacity(cap)),
                    $(
                        DataType::$kind => Storage::$kind(MutableBuffer::with_capacity(cap)),
                    )+
                    DataType::Decimal(p, s) => Storage::Decimal(MutableBuffer::with_capacity(cap), *p, *s),
                    DataType::Utf8 => Storage::Utf8(StringViewBuilder::with_capacity_and_bytes(
                        cap,
                        bytes,
                    )),
                    DataType::Binary => Storage::Binary(BinaryViewBuilder::with_capacity_and_bytes(
                        cap,
                        bytes,
                    )),
                    DataType::Variant => Storage::Variant(VariantVectorBuilder::with_capacity(cap)),
                    _ => unreachable!("unsupported DataType: {dt:?}"),
                };
                Self {
                    storage,
                    valid: None,
                    len: 0,
                }
            }

            pub fn allocated_bytes(&self) -> usize {
                self.valid
                    .as_ref()
                    .map_or(0, MutableBitmap::allocated_bytes)
                    + match &self.storage {
                        Storage::Null => 0,
                        Storage::Boolean(b) => b.allocated_bytes(),
                        $(
                            Storage::$kind(b) => b.capacity() * size_of::<$ty>(),
                        )+
                        Storage::Decimal(b, ..) => b.capacity() * size_of::<i128>(),
                        Storage::Utf8(b) => b.allocated_bytes(),
                        Storage::Binary(b) => b.allocated_bytes(),
                        Storage::Variant(b) => b.allocated_bytes(),
                    }
            }

            pub fn append_null(&mut self) {
                match &mut self.storage {
                    Storage::Boolean(b) => b.push(false),
                    $(
                        Storage::$kind(b) => b.push(<$ty>::default()),
                    )+
                    Storage::Decimal(b, ..) => b.push(0),
                    Storage::Utf8(b) => {
                        b.append_null();
                        self.len += 1;
                        return;
                    }
                    Storage::Binary(b) => {
                        b.append_null();
                        self.len += 1;
                        return;
                    }
                    Storage::Variant(b) => {
                        b.append_null();
                        self.len += 1;
                        return;
                    }
                    Storage::Null => {
                        self.len += 1;
                        return;
                    }
                }
                self.valid
                    .get_or_insert_with(|| MutableBitmap::new_all_set(self.len))
                    .push(false);
                self.len += 1;
            }

            fn appended(&mut self) {
                if let Some(valid) = &mut self.valid {
                    valid.push(true);
                }
                self.len += 1;
            }

            pub fn append_scalar(&mut self, value: &ScalarValue) -> exn::Result<(), VectorError> {
                if value.is_null() {
                    self.append_null();
                    return Ok(());
                }
                match (&mut self.storage, value) {
                    (Storage::Null, _) => {}
                    (Storage::Boolean(b), ScalarValue::Boolean(v)) => b.push(*v),
                    $(
                        (Storage::$kind(b), ScalarValue::$kind(v)) => b.push(*v),
                    )+
                    (Storage::Decimal(b, p, s), value) => {
                        let ScalarValue::Decimal128(v, _, _) = value
                            .cast_to(&DataType::Decimal(*p, *s))
                            .map_err(VectorError::from)?
                        else {
                            unreachable!()
                        };
                        b.push(v);
                    }
                    (Storage::Utf8(b), ScalarValue::Utf8(v)) => b.try_append_str(v)?,
                    (Storage::Binary(b), ScalarValue::Binary(v)) => b.try_append(v)?,
                    (Storage::Variant(b), ScalarValue::Variant(v)) => {
                        b.try_append_variant_bytes(v.as_bytes())?
                    }
                    _ => exn::bail!(VectorError::type_mismatch(format!(
                        "Column builder cannot append {value:?}"
                    ))),
                }
                self.appended();
                Ok(())
            }

            pub fn append_rows(
                &mut self,
                src: &FlatVector,
                rows: impl Iterator<Item = usize>,
            ) -> exn::Result<(), VectorError> {
                macro_rules! fixed {
                    ($buf:expr, $values:expr, $get:expr) => {{
                        let hint = rows.size_hint().0;
                        $buf.reserve(hint);
                        let Some(nulls) = src.nulls() else {
                            for row in rows {
                                $buf.push(($get)($values, row));
                            }
                            if let Some(valid) = &mut self.valid {
                                valid.append_range(None, $buf.len() - self.len);
                            }
                            self.len = $buf.len();
                            return Ok(());
                        };
                        if let Some(valid) = &mut self.valid {
                            valid.reserve(hint);
                        }
                        for row in rows {
                            let keep = nulls.is_set(row);
                            if !keep && self.valid.is_none() {
                                let mut valid = MutableBitmap::new_all_set(self.len);
                                valid.reserve(hint);
                                self.valid = Some(valid);
                            }
                            if let Some(valid) = &mut self.valid {
                                valid.push(keep);
                            }
                            $buf.push(($get)($values, row));
                            self.len += 1;
                        }
                    }};
                }
                match (&mut self.storage, src) {
                    (Storage::Null, _) => self.len += rows.count(),
                    (Storage::Boolean(b), FlatVector::Boolean { values, .. }) => {
                        fixed!(b, values, |v: &crate::Bitmap, r| v.is_set(r))
                    }
                    $(
                        (Storage::$kind(b), FlatVector::$kind { values, .. }) => {
                            fixed!(b, values.as_slice(), |v: &[$ty], r: usize| v[r])
                        }
                    )+
                    (
                        Storage::Decimal(b, p, s),
                        FlatVector::Decimal128 {
                            values,
                            precision,
                            scale,
                            ..
                        },
                    ) if p == precision && s == scale => {
                        fixed!(b, values.as_slice(), |v: &[i128], r: usize| v[r])
                    }
                    (Storage::Utf8(b), FlatVector::Utf8 { views, buffers, .. }) => {
                        for r in rows {
                            if src.is_null(r) {
                                b.append_null()
                            } else {
                                b.try_append_str(views[r].as_str(buffers))?
                            }
                            self.len += 1;
                        }
                    }
                    (Storage::Binary(b), FlatVector::Binary { views, buffers, .. }) => {
                        for r in rows {
                            if src.is_null(r) {
                                b.append_null()
                            } else {
                                b.try_append(views[r].0.as_bytes(buffers))?
                            }
                            self.len += 1;
                        }
                    }
                    (Storage::Variant(b), FlatVector::Variant { slices, arena, .. }) => {
                        for r in rows {
                            if src.is_null(r) {
                                b.append_null()
                            } else {
                                b.try_append_variant_bytes(slices[r].as_bytes(arena.as_slice()))?
                            }
                            self.len += 1;
                        }
                    }
                    _ => exn::bail!(VectorError::type_mismatch(
                        "Incompatible column builder and input vector"
                    )),
                }
                Ok(())
            }

            /// Scatters rows from `src` into multiple destination builders while hoisting the
            /// source vector type and null-bitmap dispatch out of the partition loop.
            pub fn scatter_rows<T>(
                src: &FlatVector,
                targets: &mut [T],
                part_rows: &[Vec<usize>],
                mut get_builder: impl FnMut(&mut T) -> &mut Self,
            ) -> exn::Result<(), VectorError> {
                assert_eq!(targets.len(), part_rows.len());
                macro_rules! scatter_fixed {
                    ($variant:ident, $values:expr, $nulls:expr) => {{
                        let values = $values;
                        match $nulls {
                            None => {
                                for (target, rows) in targets.iter_mut().zip(part_rows) {
                                    if rows.is_empty() {
                                        continue;
                                    }
                                    let builder = get_builder(target);
                                    match &mut builder.storage {
                                        Storage::$variant(buf) => {
                                            buf.extend_exact(rows.iter().map(|&r| values[r]));
                                            if let Some(valid) = &mut builder.valid {
                                                valid.append_range(None, rows.len());
                                            }
                                            builder.len = buf.len();
                                        }
                                        Storage::Null => builder.len += rows.len(),
                                        _ => exn::bail!(VectorError::type_mismatch(
                                            "Incompatible column builder and input vector"
                                        )),
                                    }
                                }
                            }
                            Some(nulls) => {
                                for (target, rows) in targets.iter_mut().zip(part_rows) {
                                    if rows.is_empty() {
                                        continue;
                                    }
                                    let builder = get_builder(target);
                                    match &mut builder.storage {
                                        Storage::$variant(buf) => {
                                            buf.extend_exact(rows.iter().map(|&r| values[r]));
                                            if let Some(valid) = &mut builder.valid {
                                                valid.reserve(rows.len());
                                                for &row in rows {
                                                    valid.push(nulls.is_set(row));
                                                }
                                            } else if let Some(first_null) =
                                                rows.iter().position(|&r| !nulls.is_set(r))
                                            {
                                                let mut valid = MutableBitmap::new_all_set(
                                                    builder.len + first_null,
                                                );
                                                valid.reserve(rows.len() - first_null);
                                                for &row in &rows[first_null..] {
                                                    valid.push(nulls.is_set(row));
                                                }
                                                builder.valid = Some(valid);
                                            }
                                            builder.len = buf.len();
                                        }
                                        Storage::Null => builder.len += rows.len(),
                                        _ => exn::bail!(VectorError::type_mismatch(
                                            "Incompatible column builder and input vector"
                                        )),
                                    }
                                }
                            }
                        }
                    }};
                }
                match src {
                    FlatVector::Boolean { values, nulls, .. } => match nulls.as_ref() {
                        None => {
                            for (target, rows) in targets.iter_mut().zip(part_rows) {
                                if rows.is_empty() {
                                    continue;
                                }
                                let builder = get_builder(target);
                                match &mut builder.storage {
                                    Storage::Boolean(buf) => {
                                        buf.reserve(rows.len());
                                        for &row in rows {
                                            buf.push(values.is_set(row));
                                        }
                                        if let Some(valid) = &mut builder.valid {
                                            valid.append_range(None, rows.len());
                                        }
                                        builder.len = buf.len();
                                    }
                                    Storage::Null => builder.len += rows.len(),
                                    _ => exn::bail!(VectorError::type_mismatch(
                                        "Incompatible column builder and input vector"
                                    )),
                                }
                            }
                        }
                        Some(nulls) => {
                            for (target, rows) in targets.iter_mut().zip(part_rows) {
                                if rows.is_empty() {
                                    continue;
                                }
                                let builder = get_builder(target);
                                match &mut builder.storage {
                                    Storage::Boolean(buf) => {
                                        buf.reserve(rows.len());
                                        for &row in rows {
                                            buf.push(values.is_set(row));
                                        }
                                        if let Some(valid) = &mut builder.valid {
                                            valid.reserve(rows.len());
                                            for &row in rows {
                                                valid.push(nulls.is_set(row));
                                            }
                                        } else if let Some(first_null) =
                                            rows.iter().position(|&r| !nulls.is_set(r))
                                        {
                                            let mut valid = MutableBitmap::new_all_set(
                                                builder.len + first_null,
                                            );
                                            valid.reserve(rows.len() - first_null);
                                            for &row in &rows[first_null..] {
                                                valid.push(nulls.is_set(row));
                                            }
                                            builder.valid = Some(valid);
                                        }
                                        builder.len = buf.len();
                                    }
                                    Storage::Null => builder.len += rows.len(),
                                    _ => exn::bail!(VectorError::type_mismatch(
                                        "Incompatible column builder and input vector"
                                    )),
                                }
                            }
                        }
                    },
                    $(
                        FlatVector::$kind { values, nulls } => {
                            scatter_fixed!($kind, values.as_slice(), nulls.as_ref());
                        }
                    )+
                    FlatVector::Decimal128 {
                        values,
                        nulls,
                        precision,
                        scale,
                    } => {
                        let values = values.as_slice();
                        match nulls.as_ref() {
                            None => {
                                for (target, rows) in targets.iter_mut().zip(part_rows) {
                                    if rows.is_empty() {
                                        continue;
                                    }
                                    let builder = get_builder(target);
                                    match &mut builder.storage {
                                        Storage::Decimal(buf, p, s)
                                            if p == precision && s == scale =>
                                        {
                                            buf.extend_exact(rows.iter().map(|&r| values[r]));
                                            if let Some(valid) = &mut builder.valid {
                                                valid.append_range(None, rows.len());
                                            }
                                            builder.len = buf.len();
                                        }
                                        Storage::Null => builder.len += rows.len(),
                                        _ => exn::bail!(VectorError::type_mismatch(
                                            "Incompatible column builder and input vector"
                                        )),
                                    }
                                }
                            }
                            Some(nulls) => {
                                for (target, rows) in targets.iter_mut().zip(part_rows) {
                                    if rows.is_empty() {
                                        continue;
                                    }
                                    let builder = get_builder(target);
                                    match &mut builder.storage {
                                        Storage::Decimal(buf, p, s)
                                            if p == precision && s == scale =>
                                        {
                                            buf.extend_exact(rows.iter().map(|&r| values[r]));
                                            if let Some(valid) = &mut builder.valid {
                                                valid.reserve(rows.len());
                                                for &row in rows {
                                                    valid.push(nulls.is_set(row));
                                                }
                                            } else if let Some(first_null) =
                                                rows.iter().position(|&r| !nulls.is_set(r))
                                            {
                                                let mut valid = MutableBitmap::new_all_set(
                                                    builder.len + first_null,
                                                );
                                                valid.reserve(rows.len() - first_null);
                                                for &row in &rows[first_null..] {
                                                    valid.push(nulls.is_set(row));
                                                }
                                                builder.valid = Some(valid);
                                            }
                                            builder.len = buf.len();
                                        }
                                        Storage::Null => builder.len += rows.len(),
                                        _ => exn::bail!(VectorError::type_mismatch(
                                            "Incompatible column builder and input vector"
                                        )),
                                    }
                                }
                            }
                        }
                    }
                    FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls,
                    } => {
                        let nulls = nulls.as_ref();
                        for (target, rows) in targets.iter_mut().zip(part_rows) {
                            if rows.is_empty() {
                                continue;
                            }
                            let builder = get_builder(target);
                            match &mut builder.storage {
                                Storage::Utf8(b) => {
                                    for &r in rows {
                                        if nulls.is_some_and(|n| !n.is_set(r)) {
                                            b.append_null();
                                        } else {
                                            b.try_append_str(views[r].as_str(buffers))?;
                                        }
                                        builder.len += 1;
                                    }
                                }
                                Storage::Null => builder.len += rows.len(),
                                _ => exn::bail!(VectorError::type_mismatch(
                                    "Incompatible column builder and input vector"
                                )),
                            }
                        }
                    }
                    FlatVector::Binary {
                        views,
                        buffers,
                        nulls,
                    } => {
                        let nulls = nulls.as_ref();
                        for (target, rows) in targets.iter_mut().zip(part_rows) {
                            if rows.is_empty() {
                                continue;
                            }
                            let builder = get_builder(target);
                            match &mut builder.storage {
                                Storage::Binary(b) => {
                                    for &r in rows {
                                        if nulls.is_some_and(|n| !n.is_set(r)) {
                                            b.append_null();
                                        } else {
                                            b.try_append(views[r].0.as_bytes(buffers))?;
                                        }
                                        builder.len += 1;
                                    }
                                }
                                Storage::Null => builder.len += rows.len(),
                                _ => exn::bail!(VectorError::type_mismatch(
                                    "Incompatible column builder and input vector"
                                )),
                            }
                        }
                    }
                    FlatVector::Variant {
                        slices,
                        arena,
                        nulls,
                    } => {
                        let nulls = nulls.as_ref();
                        let arena = arena.as_slice();
                        for (target, rows) in targets.iter_mut().zip(part_rows) {
                            if rows.is_empty() {
                                continue;
                            }
                            let builder = get_builder(target);
                            match &mut builder.storage {
                                Storage::Variant(b) => {
                                    for &r in rows {
                                        if nulls.is_some_and(|n| !n.is_set(r)) {
                                            b.append_null();
                                        } else {
                                            b.try_append_variant_bytes(slices[r].as_bytes(arena))?;
                                        }
                                        builder.len += 1;
                                    }
                                }
                                Storage::Null => builder.len += rows.len(),
                                _ => exn::bail!(VectorError::type_mismatch(
                                    "Incompatible column builder and input vector"
                                )),
                            }
                        }
                    }
                }
                Ok(())
            }

            pub fn truncate(&mut self, len: usize) {
                if len >= self.len {
                    return;
                }
                match &mut self.storage {
                    Storage::Null => {}
                    Storage::Boolean(b) => b.truncate(len),
                    $(
                        Storage::$kind(b) => b.resize(len, <$ty>::default()),
                    )+
                    Storage::Decimal(b, ..) => b.resize(len, 0),
                    Storage::Utf8(b) => b.truncate(len),
                    Storage::Binary(b) => b.truncate(len),
                    Storage::Variant(b) => b.truncate(len),
                }
                if let Some(valid) = &mut self.valid {
                    valid.truncate(len);
                }
                self.len = len;
            }

            pub fn finish(self) -> Vector {
                let nulls = self.valid.map(MutableBitmap::freeze);
                Vector::Flat(match self.storage {
                    Storage::Null => return Vector::new_null(DataType::Null, self.len),
                    Storage::Boolean(b) => FlatVector::Boolean {
                        values: b.freeze(),
                        nulls,
                        len: self.len,
                    },
                    $(
                        Storage::$kind(b) => FlatVector::$kind {
                            values: b.freeze(),
                            nulls,
                        },
                    )+
                    Storage::Decimal(b, precision, scale) => FlatVector::Decimal128 {
                        values: b.freeze(),
                        nulls,
                        precision,
                        scale,
                    },
                    Storage::Utf8(b) => b.finish(),
                    Storage::Binary(b) => b.finish(),
                    Storage::Variant(b) => b.finish(),
                })
            }
        }
    }
}
columns!(
    Int8(i8),
    UInt8(u8),
    Int16(i16),
    UInt16(u16),
    Int32(i32),
    UInt32(u32),
    Int64(i64),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Date32(i32),
    TimestampMicros(i64)
);
