// Copyright 2021-Present Datadog, Inc.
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

//! Dictionary-interned documents stored in a flat byte buffer (`QuickwitDocData::nodes`).
//!
//! Layout per value:
//! - `TAG_NULL` / `TAG_FALSE` / `TAG_TRUE`: 1 byte
//! - `TAG_STRING`: tag + 1-byte len (`< 0x80`) or `0x80` + `len: u32` LE + UTF-8 bytes
//! - `TAG_I64` / `TAG_U64` / `TAG_F64`: tag + 8-byte LE payload (9 bytes)
//! - `TAG_ARRAY` / `TAG_OBJECT`: tag + `len: u32` + `body_len: u32` + body bytes
//!
//! Object bodies store `len` `(key_id: u32, value)` entries sorted by `key_id`. Field names are
//! literal (`a.b` is one key).

mod dictionary;
mod parse;
mod stored_paths;
mod tantivy_document;
#[cfg(test)]
mod tests;

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

pub use dictionary::ByteDictionary;
use dictionary::ByteSlabs;
pub(crate) use dictionary::SlabSlice;
pub use parse::QuickwitDocBatch;
use serde_json::Number;
use stored_paths::StoredPathTable;
pub(crate) use tantivy_document::{ComputedLeaf, FieldBindings};
pub use tantivy_document::{MappedFields, MappedValue};

use crate::routing_expression::RoutingExprContext;

pub(crate) const TAG_NULL: u8 = 0;
pub(crate) const TAG_FALSE: u8 = 1;
pub(crate) const TAG_TRUE: u8 = 2;
pub(crate) const TAG_I64: u8 = 3;
pub(crate) const TAG_U64: u8 = 4;
pub(crate) const TAG_F64: u8 = 5;
pub(crate) const TAG_STRING: u8 = 6;
pub(crate) const TAG_ARRAY: u8 = 7;
pub(crate) const TAG_OBJECT: u8 = 8;

const LONG_LEN_TAG: u8 = 0x80;
const CONTAINER_HEADER_LEN: usize = 9;

#[inline]
fn read_bytes<const N: usize>(bytes: &[u8]) -> [u8; N] {
    bytes[..N].try_into().unwrap()
}

#[inline]
pub(crate) fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(read_bytes(bytes))
}

#[inline]
pub(crate) fn len_prefix_size(len: usize) -> usize {
    if len < LONG_LEN_TAG as usize { 1 } else { 5 }
}

#[inline]
pub(crate) fn write_len_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    if bytes.len() < LONG_LEN_TAG as usize {
        out.push(bytes.len() as u8);
    } else {
        out.push(LONG_LEN_TAG);
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    }
    out.extend_from_slice(bytes);
}

#[inline]
pub(crate) fn read_len_prefixed(bytes: &[u8]) -> (&[u8], usize) {
    let first = bytes[0];
    let (start, len) = if first < LONG_LEN_TAG {
        (1, first as usize)
    } else {
        (5, read_u32(&bytes[1..]) as usize)
    };
    (&bytes[start..start + len], start + len)
}

/// Shared dictionary and flat encoded node buffer for documents parsed in one indexing window.
#[derive(Debug, Default)]
pub struct QuickwitDocData {
    pub(crate) dictionary: ByteDictionary,
    pub(crate) nodes: ByteSlabs,
    pub(crate) stored_paths: StoredPathTable,
}

impl QuickwitDocData {
    /// Shared byte dictionary for all documents in this buffer.
    #[inline]
    pub fn dictionary(&self) -> &ByteDictionary {
        &self.dictionary
    }

    /// Retained heap bytes across the dictionary (including lookup table) and node buffer.
    pub fn mem_usage(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.dictionary.mem_usage()
            + self.nodes.mem_usage()
            + self.stored_paths.mem_usage()
    }

    pub(crate) fn clear(&mut self) {
        self.dictionary.clear();
        self.nodes.clear();
        self.stored_paths.clear();
    }
}

/// A parsed and mapped document living inside a [`QuickwitDocData`], without an `Arc` handle.
#[derive(Clone, Debug, Default)]
pub struct MappedDoc {
    pub(crate) doc_slice: SlabSlice,
    pub(crate) structure_hash: u64,
    pub(crate) bindings: FieldBindings,
}

impl MappedDoc {
    /// Order-independent 64-bit hash of the document's unique JSON leaf paths (empty objects
    /// contribute no leaves, arrays count as leaves), computed during JSON parsing.
    #[inline]
    pub fn structure_hash(&self) -> u64 {
        self.structure_hash
    }

    /// Root object view backed by `data`.
    #[inline]
    pub fn as_object<'a>(&self, data: &'a QuickwitDocData) -> QuickwitObject<'a> {
        decode_root_object(data.nodes.get(self.doc_slice))
    }

    /// Iterates over mapped Tantivy fields and values backed by `data`.
    #[inline]
    pub fn iter_fields_and_values<'a>(&'a self, data: &'a QuickwitDocData) -> MappedFields<'a> {
        MappedFields::new(
            data.nodes.get(self.doc_slice),
            &data.dictionary,
            &self.bindings,
        )
    }

    /// Heap capacity owned exclusively by this document's Tantivy field bindings.
    pub fn bindings_mem_usage(&self) -> usize {
        self.bindings.mem_usage()
    }

    /// Attaches the frozen shared `data` to form a `'static` [`QuickwitDoc`] for Tantivy.
    #[inline]
    pub fn into_quickwit_doc(self, data: Arc<QuickwitDocData>) -> QuickwitDoc {
        QuickwitDoc {
            doc_slice: self.doc_slice,
            data,
            bindings: self.bindings,
        }
    }
}

/// A parsed document referencing its root object inside a frozen shared [`QuickwitDocData`], plus
/// Tantivy field bindings populated during mapping.
#[derive(Clone, Debug, Default)]
pub struct QuickwitDoc {
    pub(crate) doc_slice: SlabSlice,
    pub(crate) data: Arc<QuickwitDocData>,
    pub(crate) bindings: FieldBindings,
}

impl QuickwitDoc {
    /// Creates a reusable document handle bound to `data` so callers can index many [`MappedDoc`]
    /// entries from the same batch via [`set_doc`](Self::set_doc) without cloning the `Arc`.
    pub fn with_data(data: Arc<QuickwitDocData>) -> Self {
        Self {
            doc_slice: SlabSlice::default(),
            data,
            bindings: FieldBindings::default(),
        }
    }

    /// Replaces the referenced document slice and field bindings while keeping the shared `data`.
    #[inline]
    pub fn set_doc(&mut self, doc: MappedDoc) {
        self.doc_slice = doc.doc_slice;
        self.bindings = doc.bindings;
    }
}

/// A borrowed document value. Field names refer to the document's dictionary.
#[derive(Clone, Copy, Debug)]
pub enum QuickwitValue<'a> {
    /// A value without children.
    Leaf(QuickwitLeafValue<'a>),
    /// An ordered sequence of values.
    Array(QuickwitArray<'a>),
    /// A nested object sharing the root's dictionary.
    Object(QuickwitObject<'a>),
}

/// A JSON scalar stored inline in the document's node buffer.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum QuickwitLeafValue<'a> {
    /// A JSON null.
    Null,
    /// A boolean.
    Bool(bool),
    /// A signed integer.
    I64(i64),
    /// An unsigned integer.
    U64(u64),
    /// A floating-point number.
    F64(f64),
    /// UTF-8 text stored inline in the document's node buffer.
    Str(&'a str),
}

fn hash_json<H: Hasher>(value: QuickwitValue<'_>, dictionary: &ByteDictionary, hasher: &mut H) {
    let mut hash_number = |value: Number| {
        hasher.write_u8(2);
        value.hash(hasher);
    };
    match value {
        QuickwitValue::Leaf(QuickwitLeafValue::Null) => hasher.write_u8(0),
        QuickwitValue::Leaf(QuickwitLeafValue::Bool(value)) => {
            hasher.write_u8(1);
            value.hash(hasher);
        }
        QuickwitValue::Leaf(QuickwitLeafValue::I64(value)) => hash_number(Number::from(value)),
        QuickwitValue::Leaf(QuickwitLeafValue::U64(value)) => hash_number(Number::from(value)),
        QuickwitValue::Leaf(QuickwitLeafValue::F64(value)) => {
            hash_number(Number::from_f64(value).expect("JSON f64 must be finite"));
        }
        QuickwitValue::Leaf(QuickwitLeafValue::Str(text)) => {
            let bytes = text.as_bytes();
            hasher.write_u8(3);
            hasher.write_u64(bytes.len() as u64);
            hasher.write(bytes);
        }
        QuickwitValue::Array(values) => {
            hasher.write_u8(4);
            hasher.write_u64(values.len() as u64);
            for value in values.iter() {
                hash_json(value, dictionary, hasher);
            }
        }
        QuickwitValue::Object(object) => {
            hasher.write_u8(5);
            hasher.write_u64(object.len() as u64);
            let mut entries: Vec<(&[u8], QuickwitValue<'_>)> = object
                .iter_ids()
                .map(|(id, value)| (dictionary.get_bytes(id), value))
                .collect();
            entries.sort_unstable_by_key(|(key, _)| *key);
            for (key, value) in entries {
                hasher.write_u64(key.len() as u64);
                hasher.write(key);
                hash_json(value, dictionary, hasher);
            }
        }
    }
}

impl RoutingExprContext for (QuickwitObject<'_>, &ByteDictionary) {
    fn hash_attribute<H: Hasher>(&self, path: &[String], hasher: &mut H) {
        let Some(value) = self.0.get_path(path, self.1) else {
            hasher.write_u8(0);
            return;
        };
        hasher.write_u8(1);
        hash_json(value, self.1, hasher);
    }
}

#[inline]
pub(crate) fn decode_value<'a>(slice: &'a [u8], offset: u32) -> (QuickwitValue<'a>, usize) {
    use QuickwitLeafValue as Leaf;
    match slice[0] {
        TAG_NULL => (QuickwitValue::Leaf(Leaf::Null), 1),
        TAG_FALSE => (QuickwitValue::Leaf(Leaf::Bool(false)), 1),
        TAG_TRUE => (QuickwitValue::Leaf(Leaf::Bool(true)), 1),
        TAG_I64 => (
            QuickwitValue::Leaf(Leaf::I64(i64::from_le_bytes(read_bytes(&slice[1..])))),
            9,
        ),
        TAG_U64 => (
            QuickwitValue::Leaf(Leaf::U64(u64::from_le_bytes(read_bytes(&slice[1..])))),
            9,
        ),
        TAG_F64 => (
            QuickwitValue::Leaf(Leaf::F64(f64::from_le_bytes(read_bytes(&slice[1..])))),
            9,
        ),
        TAG_STRING => {
            let (bytes, consumed) = read_len_prefixed(&slice[1..]);
            debug_assert!(std::str::from_utf8(bytes).is_ok());
            // SAFETY: strings are only written from valid `&str` inputs.
            let text = unsafe { std::str::from_utf8_unchecked(bytes) };
            (QuickwitValue::Leaf(Leaf::Str(text)), 1 + consumed)
        }
        TAG_ARRAY | TAG_OBJECT => {
            let len = read_u32(&slice[1..]);
            let body_len = read_u32(&slice[5..]) as usize;
            let body = &slice[CONTAINER_HEADER_LEN..CONTAINER_HEADER_LEN + body_len];
            let body_offset = offset + CONTAINER_HEADER_LEN as u32;
            let value = if slice[0] == TAG_ARRAY {
                QuickwitValue::Array(QuickwitArray {
                    body,
                    body_offset,
                    len,
                })
            } else {
                QuickwitValue::Object(QuickwitObject {
                    body,
                    body_offset,
                    len,
                })
            };
            (value, CONTAINER_HEADER_LEN + body_len)
        }
        tag => unreachable!("invalid QuickwitDoc value tag: {tag}"),
    }
}

#[inline]
pub(crate) fn value_encoded_len(slice: &[u8]) -> usize {
    match slice[0] {
        TAG_NULL | TAG_FALSE | TAG_TRUE => 1,
        TAG_I64 | TAG_U64 | TAG_F64 => 9,
        TAG_STRING => {
            let first = slice[1];
            if first < LONG_LEN_TAG {
                2 + first as usize
            } else {
                6 + read_u32(&slice[2..]) as usize
            }
        }
        TAG_ARRAY | TAG_OBJECT => CONTAINER_HEADER_LEN + read_u32(&slice[5..]) as usize,
        tag => unreachable!("invalid QuickwitDoc value tag: {tag}"),
    }
}

#[inline]
pub(crate) fn decode_root_object(doc_bytes: &[u8]) -> QuickwitObject<'_> {
    if doc_bytes.is_empty() {
        return QuickwitObject {
            body: &[],
            body_offset: 0,
            len: 0,
        };
    }
    match decode_value(doc_bytes, 0).0 {
        QuickwitValue::Object(object) => object,
        _ => unreachable!("QuickwitDoc root must be an object"),
    }
}

/// Borrowed view of an encoded object whose fields are stored in `key_id` order.
#[derive(Clone, Copy, Debug)]
pub struct QuickwitObject<'a> {
    body: &'a [u8],
    body_offset: u32,
    len: u32,
}

impl<'a> QuickwitObject<'a> {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len as usize
    }

    #[inline]
    pub(crate) fn raw_parts(self) -> (&'a [u8], u32) {
        (self.body, self.body_offset)
    }

    /// Iterates over literal field names and values.
    #[inline]
    pub fn iter(
        self,
        dictionary: &'a ByteDictionary,
    ) -> impl Iterator<Item = (&'a str, QuickwitValue<'a>)> + 'a {
        self.entries()
            .map(move |(key_id, _, _, value)| (dictionary.get_str(key_id), value))
    }

    /// Iterates over `(key_id, value)` pairs in ascending `key_id` order.
    #[inline]
    pub fn iter_ids(self) -> impl Iterator<Item = (u32, QuickwitValue<'a>)> + 'a {
        self.entries().map(|(key_id, _, _, value)| (key_id, value))
    }

    /// Looks up a field by its interned dictionary `key_id`.
    /// Entries are stored in ascending `key_id` order, so lookup stops early once passed.
    #[inline]
    pub fn get_by_id(self, target_key_id: u32) -> Option<QuickwitValue<'a>> {
        let mut body = self.body;
        let mut offset = self.body_offset;
        while !body.is_empty() {
            let key_id = read_u32(body);
            match key_id.cmp(&target_key_id) {
                Ordering::Equal => return Some(decode_value(&body[4..], offset + 4).0),
                Ordering::Greater => return None,
                Ordering::Less => {
                    let step = 4 + value_encoded_len(&body[4..]);
                    body = &body[step..];
                    offset += step as u32;
                }
            }
        }
        None
    }

    #[inline]
    pub(crate) fn next_entry(&mut self) -> Option<(u32, u32, u32, QuickwitValue<'a>)> {
        if self.body.is_empty() {
            return None;
        }
        let key_id = read_u32(self.body);
        let entry_offset = self.body_offset;
        let value_offset = entry_offset + 4;
        let (value, value_size) = decode_value(&self.body[4..], value_offset);
        let step = 4 + value_size;
        self.body = &self.body[step..];
        self.body_offset += step as u32;
        self.len -= 1;
        Some((key_id, entry_offset, value_offset, value))
    }

    #[inline]
    pub(crate) fn entries(
        mut self,
    ) -> impl Iterator<Item = (u32, u32, u32, QuickwitValue<'a>)> + 'a {
        std::iter::from_fn(move || self.next_entry())
    }

    /// Looks up a literal field name in this object.
    #[inline]
    pub fn get(self, name: &str, dictionary: &ByteDictionary) -> Option<QuickwitValue<'a>> {
        self.get_by_id(dictionary.lookup_key_id(name)?)
    }

    /// Looks up a path of literal object keys. Arrays are leaves.
    pub fn get_path(
        self,
        path: &[String],
        dictionary: &ByteDictionary,
    ) -> Option<QuickwitValue<'a>> {
        let (first, rest) = path.split_first()?;
        let mut value = self.get(first, dictionary)?;
        for key in rest {
            let QuickwitValue::Object(obj) = value else {
                return None;
            };
            value = obj.get(key, dictionary)?;
        }
        Some(value)
    }
}

/// Borrowed view of an encoded JSON array.
#[derive(Clone, Copy, Debug)]
pub struct QuickwitArray<'a> {
    body: &'a [u8],
    body_offset: u32,
    len: u32,
}

impl<'a> QuickwitArray<'a> {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len as usize
    }

    /// Returns the first element of the array, if non-empty.
    #[inline]
    pub fn first(mut self) -> Option<QuickwitValue<'a>> {
        self.next_entry().map(|(_, value)| value)
    }

    #[inline]
    pub(crate) fn iter(self) -> impl Iterator<Item = QuickwitValue<'a>> + 'a {
        self.entries().map(|(_, value)| value)
    }

    #[inline]
    pub(crate) fn next_entry(&mut self) -> Option<(u32, QuickwitValue<'a>)> {
        if self.body.is_empty() {
            return None;
        }
        let value_offset = self.body_offset;
        let (value, value_size) = decode_value(self.body, value_offset);
        self.body = &self.body[value_size..];
        self.body_offset += value_size as u32;
        self.len -= 1;
        Some((value_offset, value))
    }

    #[inline]
    pub(crate) fn entries(mut self) -> impl Iterator<Item = (u32, QuickwitValue<'a>)> + 'a {
        std::iter::from_fn(move || self.next_entry())
    }
}
