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

//! Arrow C Data Interface import of malformed schema and array descriptors.
//!
//! The input drives a generator that builds `ArrowSchema` / `ArrowArray` trees with arbitrary
//! format strings, names, metadata, flags, child counts, lengths, offsets, null counts, buffer
//! counts, null pointers, offsets, and payload bytes.
//!
//! The interface carries no buffer sizes, so a consumer must trust the producer for the extent of
//! each buffer. The generator therefore upholds exactly that part of the contract and nothing
//! else: every non-null pointer refers to a live allocation that covers `offset + length`
//! elements of the layout its format declares, every variable-width offset stays within its data
//! buffer, and view `sizes` match their buffers. Everything the importer can check — negative or
//! oversized lengths and offsets, nested offsets beyond a child's length, non-monotonic offsets,
//! null counts, child and buffer counts, null pointers, invalid UTF-8, unknown formats, and
//! malformed metadata — is left to the fuzzer.

use std::ffi::CString;
use std::os::raw::c_void;
use std::ptr;

use goose_io::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use goose_io::arrow_ffi::ARROW_FLAG_NULLABLE;
use goose_io::arrow_ffi::ArrowArray;
use goose_io::arrow_ffi::ArrowSchema;
use goose_io::arrow_ffi::VARIANT_EXTENSION_NAME;
use goose_io::arrow_ffi::import_arrow_batch;
use goose_io::arrow_ffi::import_arrow_schema;
use goose_ir::DataType;
use goose_ir::ScalarValue;

/// Formats the importer understands, plus near misses it must reject.
const FORMATS: &[&str] = &[
    "n",
    "b",
    "c",
    "C",
    "s",
    "S",
    "i",
    "I",
    "l",
    "L",
    "e",
    "f",
    "g",
    "z",
    "Z",
    "u",
    "U",
    "vu",
    "vz",
    "w:4",
    "w:0",
    "w:x",
    "d:10,2",
    "d:38,10,128",
    "d:5,2,256",
    "d:39,0",
    "d:3",
    "tdD",
    "tdm",
    "tts",
    "ttm",
    "ttu",
    "ttn",
    "tDs",
    "tDu",
    "tsu:",
    "tsu:UTC",
    "tss:",
    "tsm:+01:00",
    "tsn:",
    "tsq:",
    "+s",
    "+l",
    "+L",
    "+m",
    "+w:2",
    "+w:0",
    "+w:-1",
    "+r",
    "",
];
const INDEX_FORMATS: &[&str] = &["c", "C", "s", "S", "i", "I", "l", "L", "g"];
/// Nesting beyond this depth only produces primitive fields.
const MAX_DEPTH: usize = 3;

/// Builds and imports one schema and one batch described by `data`.
pub fn fuzz_once(data: &[u8]) {
    let mut input = Input { data, pos: 0 };
    let schema_spec = SchemaSpec::root(&mut input);
    let schema = OwnedSchema::new(&schema_spec);
    // SAFETY: OwnedSchema retains the strings, metadata and child and dictionary trees.
    let imported = unsafe { import_arrow_schema(&schema.raw) };
    let spec = ArraySpec::generate(&mut input, &schema_spec);
    let array = OwnedArray::new(&spec);
    // SAFETY: This upholds exactly the caller contract in `import_arrow_batch`'s `# Safety`
    // section and nothing more. `schema` and `array` own every string, metadata block, pointer
    // array, child, dictionary, and buffer they reference; pointer arrays hold exactly
    // `n_children` / `n_buffers` entries whenever those counts are positive; every non-null
    // buffer covers `offset + length` elements of the layout its own format declares
    // (`ArraySpec::generate`); variable-width offsets never exceed their data buffer; view sizes
    // equal their buffers; and metadata is well formed up to its first negative length. The
    // remaining malformations (negative lengths, offsets and counts, null required pointers,
    // non-monotonic or oversized nested offsets, bad formats, invalid UTF-8) are ones that
    // contract lists as validated.
    let batch = unsafe { import_arrow_batch(&schema.raw, &array.raw) };
    if let Ok(batch) = batch {
        let mut imported = imported.expect("a schema that imports a batch must import alone");
        // A null struct masks every child. An unknown count (-1) also uses the bitmap.
        if spec.null_count != 0
            && let Some(Some(bits)) = spec.buffers.first()
            && (spec.offset..spec.offset + spec.length)
                .any(|i| bits[i as usize / 8] & (1 << (i % 8)) == 0)
        {
            for field in &mut imported.fields {
                field.nullable = true;
            }
        }
        assert_eq!(batch.schema.as_ref(), &imported);
        for row in 0..batch.num_rows.min(64) {
            let _ = batch.get_row(row);
        }
    }
}

/// Check known-good descriptors independently of the arbitrary-input generator.
pub fn check_valid_imports() {
    use ScalarValue::*;

    let ints = [7_i32, -8, 9, 10, i32::MAX];
    let offsets = [0_i32, 1, 3, 3, 4, 6];
    for (format, data, values) in [
        (
            "i",
            vec![ints.into_iter().flat_map(i32::to_ne_bytes).collect()],
            [
                Int32(7),
                Int32(-8),
                Int32(9),
                Null(DataType::Int32),
                Int32(i32::MAX),
            ],
        ),
        (
            "b",
            vec![vec![0b1_0010]],
            [
                Boolean(false),
                Boolean(true),
                Boolean(false),
                Null(DataType::Boolean),
                Boolean(true),
            ],
        ),
        (
            "u",
            vec![
                offsets.into_iter().flat_map(i32::to_ne_bytes).collect(),
                "aéxyz".as_bytes().to_vec(),
            ],
            [
                Utf8("a".into()),
                Utf8("é".into()),
                Utf8(String::new()),
                Null(DataType::Utf8),
                Utf8("yz".into()),
            ],
        ),
    ] {
        let schema = OwnedSchema::new(&SchemaSpec {
            format: b"+s".to_vec(),
            flags: ARROW_FLAG_NULLABLE,
            children: vec![SchemaSpec {
                format: format.as_bytes().to_vec(),
                flags: ARROW_FLAG_NULLABLE,
                ..Default::default()
            }],
            ..Default::default()
        });
        // SAFETY: `OwnedSchema` owns a valid, null-terminated Arrow C schema tree for the call.
        let imported = unsafe { import_arrow_schema(&schema.raw) }.expect("valid schema");
        assert_eq!(imported.field(0).data_type, values[0].data_type());

        // Physical row 3 is null in the child. Sliced parents also mask physical row 2.
        for (root, child, nulls) in [(0, 0, 0), (1, 0, 1), (0, 1, -1), (1, 1, 1)] {
            let start = root + child;
            let array = OwnedArray::new(&ArraySpec {
                length: 5 - start,
                offset: root,
                null_count: nulls,
                buffers: vec![(nulls != 0).then(|| vec![0b1_1011 >> child])],
                children: vec![ArraySpec {
                    length: 5 - child,
                    offset: child,
                    null_count: 1,
                    buffers: std::iter::once(Some(vec![0b1_0111]))
                        .chain(data.iter().cloned().map(Some))
                        .collect(),
                    ..Default::default()
                }],
                ..Default::default()
            });
            // SAFETY: The owned descriptors keep all slots and buffers live. Both offsets
            // together leave at most five values, with six UTF-8 offsets into six bytes.
            let batch =
                unsafe { import_arrow_batch(&schema.raw, &array.raw) }.expect("valid batch");
            assert_eq!(*batch.schema, imported);
            assert_eq!(batch.num_rows, values.len() - start as usize);
            let column = batch.column(0);
            for (row, value) in values[start as usize..].iter().enumerate() {
                let expected = if nulls != 0 && row + start as usize == 2 {
                    Null(value.data_type())
                } else {
                    value.clone()
                };
                assert_eq!(column.is_null(row), expected.is_null());
                assert_eq!(column.get_scalar(row), expected);
            }
        }
    }
}

/// Reads generator choices from the fuzz input, yielding zeros once it is exhausted.
struct Input<'a> {
    data: &'a [u8],
    pos: usize,
}

impl Input<'_> {
    fn byte(&mut self) -> u8 {
        let byte = self.data.get(self.pos).copied().unwrap_or(0);
        self.pos += 1;
        byte
    }

    fn below(&mut self, n: usize) -> usize {
        usize::from(self.byte()) % n
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.byte()).collect()
    }

    /// Mostly printable ASCII with occasional multi-byte and invalid UTF-8 sequences, never NUL.
    fn text(&mut self, len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            match self.byte() {
                0..=7 => out.extend_from_slice("é".as_bytes()),
                8..=11 => out.push(0xFF),
                12..=13 => out.push(0xC3),
                byte => out.push(b' ' + byte % 95),
            }
        }
        out.truncate(len);
        out
    }
}

/// Physical buffer layout implied by a format string, used only to size allocations.
#[derive(Clone, Copy)]
enum Layout {
    Null,
    Bits,
    Fixed(usize),
    Bytes {
        wide: bool,
    },
    View,
    List {
        wide: bool,
    },
    FixedList,
    Struct,
    Map,
    /// A format the importer rejects; no buffers are provided.
    Opaque,
}

fn layout(format: &[u8]) -> Layout {
    let Ok(format) = std::str::from_utf8(format) else {
        return Layout::Opaque;
    };
    match format {
        "n" => Layout::Null,
        "b" => Layout::Bits,
        "c" | "C" => Layout::Fixed(1),
        "s" | "S" | "e" => Layout::Fixed(2),
        "i" | "I" | "f" | "tdD" | "tts" | "ttm" => Layout::Fixed(4),
        "l" | "L" | "g" | "tdm" | "ttu" | "ttn" | "tDs" | "tDm" | "tDu" | "tDn" => Layout::Fixed(8),
        "u" | "z" => Layout::Bytes { wide: false },
        "U" | "Z" => Layout::Bytes { wide: true },
        "vu" | "vz" => Layout::View,
        "+l" => Layout::List { wide: false },
        "+L" => Layout::List { wide: true },
        "+m" => Layout::Map,
        "+s" => Layout::Struct,
        _ if format.starts_with("+w:") => Layout::FixedList,
        _ if format.starts_with("d:") => Layout::Fixed(16),
        _ if format.starts_with("ts") && format.as_bytes().get(3) == Some(&b':') => {
            Layout::Fixed(8)
        }
        _ => match format.strip_prefix("w:").map(str::parse::<usize>) {
            Some(Ok(width)) if width <= 64 => Layout::Fixed(width),
            _ => Layout::Opaque,
        },
    }
}

#[derive(Default)]
struct SchemaSpec {
    format: Vec<u8>,
    name: Option<Vec<u8>>,
    metadata: Option<Vec<u8>>,
    flags: i64,
    children: Vec<SchemaSpec>,
    /// `Some(-1)` declares a negative count; `Some(n > 0)` declares children with a null array.
    declared_children: Option<i64>,
    null_child: Option<usize>,
    dictionary: Option<Box<SchemaSpec>>,
}

impl SchemaSpec {
    fn root(input: &mut Input<'_>) -> Self {
        let mut root = Self::field(input, 0);
        root.format = if input.below(32) == 0 {
            input.text(2)
        } else {
            b"+s".to_vec()
        };
        root.dictionary = None;
        root.children = (0..1 + input.below(3))
            .map(|_| Self::field(input, 1))
            .collect();
        root
    }

    fn field(input: &mut Input<'_>, depth: usize) -> Self {
        let mut format = if input.below(16) == 0 {
            let len = input.below(5);
            input.text(len)
        } else {
            input.pick(FORMATS).as_bytes().to_vec()
        };
        if depth >= MAX_DEPTH && format.first() == Some(&b'+') {
            format = b"i".to_vec();
        }
        let children = match format.as_slice() {
            b"+s" => (0..input.below(4))
                .map(|_| Self::field(input, depth + 1))
                .collect(),
            b"+m" => {
                let mut entries = Self::field(input, depth + 1);
                entries.format = b"+s".to_vec();
                entries.dictionary = None;
                entries.children =
                    vec![Self::field(input, depth + 2), Self::field(input, depth + 2)];
                if input.below(2) == 0 {
                    entries.children[0].format = input.pick(&["u", "i", "l"]).as_bytes().to_vec();
                    entries.children[0].dictionary = None;
                }
                vec![entries]
            }
            [b'+', ..] => (0..input.pick(&[1, 1, 1, 0, 2]))
                .map(|_| Self::field(input, depth + 1))
                .collect(),
            _ => Vec::new(),
        };
        let dictionary = (depth < MAX_DEPTH && input.below(10) == 0).then(|| {
            format = input.pick(INDEX_FORMATS).as_bytes().to_vec();
            Box::new(Self::field(input, depth + 1))
        });
        let name = match input.below(12) {
            0 => None,
            1 => {
                let len = input.below(6);
                Some(input.text(len))
            }
            choice => Some(format!("f{choice}").into_bytes()),
        };
        Self {
            format,
            name,
            metadata: metadata(input),
            flags: input.pick(&[0, 2, 2, 1, 4, -1]),
            declared_children: match input.below(24) {
                0 => Some(-1),
                1 => Some(children.len() as i64 + 1),
                _ => None,
            },
            null_child: (!children.is_empty() && input.below(24) == 0)
                .then(|| input.below(children.len())),
            children,
            dictionary,
        }
    }
}

/// Arrow metadata: `[i32 count]` then `count` pairs of `[i32 len][bytes]` key and value.
fn metadata(input: &mut Input<'_>) -> Option<Vec<u8>> {
    let pairs: Vec<(Vec<u8>, Vec<u8>)> = match input.below(6) {
        0 => vec![(
            ARROW_EXTENSION_NAME_KEY.as_bytes().to_vec(),
            VARIANT_EXTENSION_NAME.as_bytes().to_vec(),
        )],
        1 => (0..1 + input.below(2))
            .map(|_| {
                let key_len = input.below(8);
                let key = input.text(key_len);
                let value_len = input.below(8);
                (key, input.text(value_len))
            })
            .collect(),
        2 => {
            // A negative key length ends parsing before any bytes are read.
            let mut out = 1i32.to_ne_bytes().to_vec();
            out.extend((-1i32).to_ne_bytes());
            return Some(out);
        }
        3 => return Some((-1i32).to_ne_bytes().to_vec()),
        _ => return None,
    };
    let mut out = (pairs.len() as i32).to_ne_bytes().to_vec();
    for (key, value) in pairs {
        for part in [key, value] {
            out.extend((part.len() as i32).to_ne_bytes());
            out.extend(part);
        }
    }
    Some(out)
}

#[derive(Default)]
struct ArraySpec {
    length: i64,
    offset: i64,
    null_count: i64,
    buffers: Vec<Option<Vec<u8>>>,
    negative_buffer_count: bool,
    children: Vec<ArraySpec>,
    null_child: Option<usize>,
    dictionary: Option<Box<ArraySpec>>,
}

impl ArraySpec {
    /// Generates an array whose buffers cover the extent `schema`'s format implies.
    fn generate(input: &mut Input<'_>, schema: &SchemaSpec) -> Self {
        let length: i64 = input.pick(&[0, 1, 2, 3, 5, 8, 17, 33, -1]);
        let offset: i64 = input.pick(&[0, 0, 0, 1, 3, -1]);
        let null_count = input.pick(&[0, 0, -1, 1, length, length + 1, -2]);
        let extent = usize::try_from(length.max(0) + offset.max(0)).expect("small extent");
        let validity = (input.below(4) != 0).then(|| input.bytes(extent.div_ceil(8)));

        let mut children = Vec::new();
        let layout = layout(&schema.format);
        let mut buffers = match layout {
            Layout::Null | Layout::Opaque => Vec::new(),
            Layout::Bits => vec![validity, Some(input.bytes(extent.div_ceil(8)))],
            Layout::Fixed(width) => vec![validity, Some(input.bytes(extent * width))],
            Layout::Bytes { wide } => {
                let data_len = input.below(48);
                let data = input.text(data_len);
                let offsets = offsets(input, extent + 1, data.len(), 0, wide);
                vec![validity, Some(offsets), Some(data)]
            }
            Layout::View => {
                let variadic: Vec<Vec<u8>> = (0..input.below(3))
                    .map(|_| {
                        let len = input.below(40);
                        input.text(len)
                    })
                    .collect();
                let mut views = Vec::with_capacity(extent * 16);
                for _ in 0..extent {
                    let choice = input.byte();
                    let size: i32 = match choice % 8 {
                        0 => -1,
                        1..=3 => i32::from(choice / 8 % 13),
                        _ => 13 + i32::from(choice / 8 % 32),
                    };
                    views.extend(size.to_ne_bytes());
                    if size <= 12 {
                        views.extend(input.text(12));
                    } else {
                        views.extend(input.text(4));
                        views.extend(input.pick(&[0i32, 1, 2, -1]).to_ne_bytes());
                        views.extend((input.below(48) as i32).to_ne_bytes());
                    }
                }
                let sizes: Vec<u8> = variadic
                    .iter()
                    .flat_map(|data| (data.len() as i64).to_ne_bytes())
                    .collect();
                let mut buffers = vec![validity, Some(views)];
                let with_sizes = !variadic.is_empty() || input.below(2) == 0;
                buffers.extend(variadic.into_iter().map(Some));
                if with_sizes {
                    buffers.push(Some(sizes));
                }
                buffers
            }
            Layout::List { .. } | Layout::Map if !schema.children.is_empty() => {
                let items = Self::generate(input, &schema.children[0]);
                let item_len = usize::try_from(items.length.max(0)).expect("small length");
                children.push(items);
                // Maps always use 32-bit offsets.
                let wide = matches!(layout, Layout::List { wide: true });
                vec![
                    validity,
                    Some(offsets(input, extent + 1, item_len, 2, wide)),
                ]
            }
            Layout::List { .. } | Layout::Map => vec![validity],
            Layout::FixedList | Layout::Struct => {
                children.extend(
                    schema
                        .children
                        .iter()
                        .map(|spec| Self::generate(input, spec)),
                );
                vec![validity]
            }
        };
        if !matches!(layout, Layout::View) {
            match input.below(16) {
                0 => {
                    buffers.pop();
                }
                1 if !buffers.is_empty() => {
                    let at = input.below(buffers.len());
                    buffers[at] = None;
                }
                2 => buffers.push(None),
                _ => {}
            }
        }
        if input.below(16) == 0 {
            children.pop();
        }
        let dictionary = match &schema.dictionary {
            Some(spec) if input.below(16) != 0 => Some(Box::new(Self::generate(input, spec))),
            _ => None,
        };
        Self {
            length,
            offset,
            null_count,
            buffers,
            negative_buffer_count: input.below(32) == 0,
            null_child: (!children.is_empty() && input.below(24) == 0)
                .then(|| input.below(children.len())),
            children,
            dictionary,
        }
    }
}

/// `count` native-endian offsets, mostly non-decreasing, never above `limit + overshoot`.
fn offsets(
    input: &mut Input<'_>,
    count: usize,
    limit: usize,
    overshoot: usize,
    wide: bool,
) -> Vec<u8> {
    let ceiling = (limit + overshoot) as i64;
    let mut current = 0i64;
    let mut out = Vec::with_capacity(count * 8);
    for _ in 0..count {
        let choice = input.byte();
        let value = match choice % 16 {
            0 => -1,
            1 => current - 1,
            2 => ceiling,
            _ => {
                current = (current + i64::from(choice / 16 % 4)).min(limit as i64);
                current
            }
        }
        .min(ceiling);
        if wide {
            out.extend(value.to_ne_bytes());
        } else {
            out.extend((value as i32).to_ne_bytes());
        }
    }
    out
}

/// An `ArrowSchema` tree whose strings, metadata, and child arrays live as long as it does.
struct OwnedSchema {
    raw: Box<ArrowSchema>,
    _strings: Vec<CString>,
    _metadata: Option<Vec<u8>>,
    _children: Vec<OwnedSchema>,
    _child_ptrs: Vec<*mut ArrowSchema>,
    _dictionary: Option<Box<OwnedSchema>>,
}

impl OwnedSchema {
    fn new(spec: &SchemaSpec) -> Self {
        let mut children: Vec<OwnedSchema> = spec.children.iter().map(Self::new).collect();
        let mut child_ptrs: Vec<*mut ArrowSchema> = children
            .iter_mut()
            .enumerate()
            .map(|(index, child)| {
                if spec.null_child == Some(index) {
                    ptr::null_mut()
                } else {
                    ptr::from_mut(child.raw.as_mut())
                }
            })
            .collect();
        let mut dictionary = spec.dictionary.as_deref().map(|d| Box::new(Self::new(d)));
        let format = CString::new(spec.format.clone()).expect("generated formats exclude NUL");
        let name = spec
            .name
            .clone()
            .map(|name| CString::new(name).expect("generated names exclude NUL"));
        let (n_children, children_ptr) = match spec.declared_children {
            Some(count) if count > 0 => (count, ptr::null_mut()),
            Some(count) => (count, child_ptrs.as_mut_ptr()),
            None => (child_ptrs.len() as i64, child_ptrs.as_mut_ptr()),
        };
        let metadata = spec.metadata.clone();
        let mut raw = Box::new(ArrowSchema::empty());
        raw.format = format.as_ptr();
        raw.name = name.as_ref().map_or(ptr::null(), |name| name.as_ptr());
        raw.metadata = metadata
            .as_ref()
            .map_or(ptr::null(), |bytes| bytes.as_ptr().cast());
        raw.flags = spec.flags;
        raw.n_children = n_children;
        raw.children = children_ptr;
        raw.dictionary = dictionary
            .as_mut()
            .map_or(ptr::null_mut(), |d| ptr::from_mut(d.raw.as_mut()));
        Self {
            raw,
            _strings: [Some(format), name].into_iter().flatten().collect(),
            _metadata: metadata,
            _children: children,
            _child_ptrs: child_ptrs,
            _dictionary: dictionary,
        }
    }
}

/// An `ArrowArray` tree whose buffers and child arrays live as long as it does.
struct OwnedArray {
    raw: Box<ArrowArray>,
    _buffers: Vec<Vec<u64>>,
    _buffer_ptrs: Vec<*const c_void>,
    _children: Vec<OwnedArray>,
    _child_ptrs: Vec<*mut ArrowArray>,
    _dictionary: Option<Box<OwnedArray>>,
}

impl OwnedArray {
    fn new(spec: &ArraySpec) -> Self {
        // Eight-byte words keep fixed-width buffers aligned; the extra word is slack.
        let buffers: Vec<Vec<u64>> = spec
            .buffers
            .iter()
            .map(|bytes| {
                let bytes = bytes.as_deref().unwrap_or_default();
                let mut words = vec![0u64; bytes.len().div_ceil(8) + 1];
                for (word, chunk) in words.iter_mut().zip(bytes.chunks(8)) {
                    let mut le = [0u8; 8];
                    le[..chunk.len()].copy_from_slice(chunk);
                    *word = u64::from_ne_bytes(le);
                }
                words
            })
            .collect();
        let mut buffer_ptrs: Vec<*const c_void> = spec
            .buffers
            .iter()
            .zip(&buffers)
            .map(|(bytes, words)| {
                if bytes.is_some() {
                    words.as_ptr().cast()
                } else {
                    ptr::null()
                }
            })
            .collect();
        let mut children: Vec<OwnedArray> = spec.children.iter().map(Self::new).collect();
        let mut child_ptrs: Vec<*mut ArrowArray> = children
            .iter_mut()
            .enumerate()
            .map(|(index, child)| {
                if spec.null_child == Some(index) {
                    ptr::null_mut()
                } else {
                    ptr::from_mut(child.raw.as_mut())
                }
            })
            .collect();
        let mut dictionary = spec.dictionary.as_deref().map(|d| Box::new(Self::new(d)));
        let n_buffers = if spec.negative_buffer_count {
            -1
        } else {
            buffer_ptrs.len() as i64
        };
        let mut raw = Box::new(ArrowArray::empty());
        raw.length = spec.length;
        raw.null_count = spec.null_count;
        raw.offset = spec.offset;
        raw.n_buffers = n_buffers;
        raw.n_children = child_ptrs.len() as i64;
        raw.buffers = buffer_ptrs.as_mut_ptr();
        raw.children = child_ptrs.as_mut_ptr();
        raw.dictionary = dictionary
            .as_mut()
            .map_or(ptr::null_mut(), |d| ptr::from_mut(d.raw.as_mut()));
        Self {
            raw,
            _buffers: buffers,
            _buffer_ptrs: buffer_ptrs,
            _children: children,
            _child_ptrs: child_ptrs,
            _dictionary: dictionary,
        }
    }
}

/// Inputs that start the generator from each listed format, followed by a varied byte pattern.
pub fn corpus() -> Vec<Vec<u8>> {
    (0..FORMATS.len())
        .map(|index| {
            let mut input = vec![1, index as u8];
            input.extend((0..192usize).map(|j| (j * 37 + index * 11) as u8));
            input
        })
        .collect()
}
