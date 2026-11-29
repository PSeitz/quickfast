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

use std::sync::Arc;

use serde::Serialize;
use serde::de::Error;
use simd_json::value::tape::Node;
use simd_json::{Buffers, INPUT_PADDING, StaticNode, Tape, fill_tape_padded};

use super::dictionary::SlabSlice;
use super::{
    ByteDictionary, INLINE_LONG_LEN_TAG, MappedDoc, QuickwitDoc, QuickwitDocData,
    QuickwitObjectRef, TAG_ARRAY, TAG_F64, TAG_FALSE, TAG_I64, TAG_INLINE_STRING, TAG_NULL,
    TAG_OBJECT, TAG_STRING, TAG_TRUE, TAG_U64, decode_root_object,
};
use crate::doc_mapper::Partition;
use crate::{DocMapper, DocParsingError};

// Release temporary parser scratch spikes after a batch containing an oversized document.
const MAX_RETAINED_SCRATCH_CAPACITY: usize = 256 * 1024;

// The input length stays outside the result so rejected documents count towards byte metrics.
type MappedEntry = (usize, Result<(Partition, QuickwitDoc), DocParsingError>);
type PendingMappedEntry = (usize, Result<(Partition, MappedDoc), DocParsingError>);

/// Parses and maps JSON documents into one flat byte buffer with a shared dictionary.
pub struct QuickwitDocBatch {
    pub(super) data: QuickwitDocData,
    // `(original_len, doc_slice, structure_hash, paths_hash)`.
    pub(super) docs: Vec<(usize, SlabSlice, u64, u64)>,
    scratch: Vec<u8>,
    node_scratch: Vec<u8>,
    simd_buffers: Buffers,
    tape: Tape<'static>,
    key_scratch: Vec<u64>,
}

impl Default for QuickwitDocBatch {
    fn default() -> Self {
        Self {
            data: QuickwitDocData::default(),
            docs: Vec::new(),
            scratch: Vec::new(),
            node_scratch: Vec::new(),
            simd_buffers: Buffers::default(),
            tape: Tape(Vec::new()),
            key_scratch: Vec::new(),
        }
    }
}

impl QuickwitDocBatch {
    /// Appends a JSON object from bytes. Only whitespace may follow the object.
    pub fn parse(&mut self, input: &[u8]) -> serde_json::Result<()> {
        let len = input.len();
        self.scratch.clear();
        self.scratch.reserve(len + INPUT_PADDING);
        self.scratch.extend_from_slice(input);
        self.parse_scratch(len, len)
    }

    /// Serializes a JSON object value into the batch scratch buffer and parses it.
    pub fn push_serialize(
        &mut self,
        value: &impl Serialize,
        original_len: usize,
    ) -> serde_json::Result<()> {
        self.scratch.clear();
        serde_json::to_writer(&mut self.scratch, value)?;
        let len = self.scratch.len();
        self.parse_scratch(len, original_len)
    }

    /// Appends a document with a single `plain_text` field, retaining the UTF-8 byte length.
    pub fn push_plain_text(&mut self, text: &str) -> serde_json::Result<()> {
        push_doc(
            &mut self.data,
            &mut self.docs,
            &mut self.node_scratch,
            text.len(),
            |dictionary, out| {
                let key = dictionary.intern_key("plain_text").map_err(Error::custom)?;
                write_container(out, TAG_OBJECT, 1, |out| {
                    out.extend_from_slice(&key.to_le_bytes());
                    write_string(dictionary, out, text)
                })?;
                let hash = mix64(key as u64 + 1);
                Ok((hash, hash))
            },
        )
    }

    fn parse_scratch(&mut self, json_len: usize, original_len: usize) -> serde_json::Result<()> {
        self.scratch.resize(json_len + INPUT_PADDING, 0);
        let mut tape = std::mem::replace(&mut self.tape, Tape(Vec::new())).reset();
        let result = fill_tape_padded(
            &mut self.scratch,
            json_len,
            &mut self.simd_buffers,
            &mut tape,
        )
        .map_err(Error::custom)
        .and_then(|()| {
            let mut cursor = 0;
            self.key_scratch.clear();
            push_doc(
                &mut self.data,
                &mut self.docs,
                &mut self.node_scratch,
                original_len,
                |dictionary, out| {
                    let mut structure_hash = 0u64;
                    let mut paths_hash = 0u64;
                    write_tape_object(
                        &tape.0,
                        &mut cursor,
                        dictionary,
                        out,
                        &mut self.key_scratch,
                        0,
                        &mut structure_hash,
                        &mut paths_hash,
                    )?;
                    if cursor != tape.0.len() {
                        return Err(Error::custom("trailing characters"));
                    }
                    Ok((structure_hash, paths_hash))
                },
            )
        });
        self.tape = tape.reset();
        result
    }

    /// Borrows the open shared dictionary and node buffer accumulated since the last
    /// [`take_data`](Self::take_data).
    #[inline]
    pub fn doc_data(&self) -> &QuickwitDocData {
        &self.data
    }

    /// Maps all parsed documents currently queued in this batch against the open
    /// [`QuickwitDocData`] without resetting the dictionary, so subsequent calls
    /// continue sharing the same dictionary IDs until [`take_data`](Self::take_data)
    /// is called.
    pub fn map_pending(&mut self, mapper: &DocMapper) -> Vec<PendingMappedEntry> {
        let mut results = Vec::with_capacity(self.docs.len());
        for (len, doc_slice, structure_hash, paths_hash) in self.docs.drain(..) {
            let object = decode_root_object(self.data.nodes.get(doc_slice));
            let partition = mapper.quickwit_partition(&QuickwitObjectRef {
                object,
                dictionary: &self.data.dictionary,
            });
            let checkpoint = self.data.dictionary.len();
            let result = mapper
                .map_tantivy_fields(object, &mut self.data.dictionary, len as u64)
                .inspect_err(|_| self.data.dictionary.truncate(checkpoint))
                .map(|bindings| {
                    let mut doc = MappedDoc {
                        doc_slice,
                        structure_hash,
                        bindings,
                    };
                    mapper.add_field_presence(&self.data, &mut doc);
                    self.data.stored_paths.register_doc(
                        paths_hash,
                        self.data.nodes.get(doc_slice),
                        &doc.bindings,
                        &self.data.dictionary,
                        mapper.schema_ref(),
                    );
                    (partition, doc)
                });
            results.push((len, result));
        }
        if self.scratch.capacity() > MAX_RETAINED_SCRATCH_CAPACITY
            || self.node_scratch.capacity() > MAX_RETAINED_SCRATCH_CAPACITY
        {
            self.scratch = Vec::new();
            self.node_scratch = Vec::new();
            self.simd_buffers = Buffers::default();
            self.tape = Tape(Vec::new());
            self.key_scratch = Vec::new();
        }
        results
    }

    /// Takes the accumulated [`QuickwitDocData`], resetting the internal dictionary and node
    /// buffer for the next indexing window while retaining parser scratch buffers.
    pub fn take_data(&mut self) -> Arc<QuickwitDocData> {
        Arc::new(std::mem::take(&mut self.data))
    }

    /// Maps all roots and attaches the shared [`QuickwitDocData`] to each returned
    /// [`QuickwitDoc`]. Resets the batch while retaining scratch buffers for reuse.
    pub fn map<'a>(
        &mut self,
        mapper: &'a DocMapper,
    ) -> impl ExactSizeIterator<Item = MappedEntry> + use<'a> {
        let results = self.map_pending(mapper);
        let data = self.take_data();
        results.into_iter().map(move |(len, result)| {
            (
                len,
                result.map(|(partition, doc)| (partition, doc.into_quickwit_doc(data.clone()))),
            )
        })
    }
}

#[inline]
fn mix64(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[inline]
fn write_string(
    dictionary: &mut ByteDictionary,
    out: &mut Vec<u8>,
    text: &str,
) -> serde_json::Result<()> {
    if let Some(id) = dictionary
        .try_intern_value_str(text)
        .map_err(Error::custom)?
    {
        out.push(TAG_STRING);
        out.extend_from_slice(&id.to_le_bytes());
        return Ok(());
    }
    let bytes = text.as_bytes();
    out.push(TAG_INLINE_STRING);
    if bytes.len() < INLINE_LONG_LEN_TAG as usize {
        out.push(bytes.len() as u8);
    } else {
        let len = u32::try_from(bytes.len()).map_err(|_| Error::custom("string exceeds 4 GiB"))?;
        out.push(INLINE_LONG_LEN_TAG);
        out.extend_from_slice(&len.to_le_bytes());
    }
    out.extend_from_slice(bytes);
    Ok(())
}

fn push_doc(
    data: &mut QuickwitDocData,
    docs: &mut Vec<(usize, SlabSlice, u64, u64)>,
    node_scratch: &mut Vec<u8>,
    original_len: usize,
    write_object: impl FnOnce(&mut ByteDictionary, &mut Vec<u8>) -> serde_json::Result<(u64, u64)>,
) -> serde_json::Result<()> {
    let dict_checkpoint = data.dictionary.len();
    node_scratch.clear();
    let (structure_hash, paths_hash) = match write_object(&mut data.dictionary, node_scratch) {
        Ok(hashes) => hashes,
        Err(err) => {
            data.dictionary.truncate(dict_checkpoint);
            return Err(err);
        }
    };
    let doc_slice = data.nodes.append(node_scratch).map_err(|err| {
        data.dictionary.truncate(dict_checkpoint);
        Error::custom(err)
    })?;
    docs.push((original_len, doc_slice, structure_hash, paths_hash));
    Ok(())
}

fn write_container(
    out: &mut Vec<u8>,
    tag: u8,
    len: usize,
    write_body: impl FnOnce(&mut Vec<u8>) -> serde_json::Result<()>,
) -> serde_json::Result<()> {
    out.push(tag);
    out.extend_from_slice(&(len as u32).to_le_bytes());
    let body_len_pos = out.len();
    out.extend_from_slice(&0u32.to_le_bytes());
    let body_start = out.len();
    write_body(out)?;
    let body_len = u32::try_from(out.len() - body_start)
        .map_err(|_| Error::custom("document exceeds 4 GiB"))?;
    out[body_len_pos..body_len_pos + 4].copy_from_slice(&body_len.to_le_bytes());
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn write_tape_object<'a>(
    tape: &[Node<'a>],
    cursor: &mut usize,
    dictionary: &mut ByteDictionary,
    out: &mut Vec<u8>,
    key_scratch: &mut Vec<u64>,
    path_hash: u64,
    structure_acc: &mut u64,
    paths_acc: &mut u64,
) -> serde_json::Result<()> {
    let Some(&Node::Object { len, .. }) = tape.get(*cursor) else {
        return Err(Error::custom("expected an object"));
    };
    *cursor += 1;

    let scratch_base = key_scratch.len();
    for _ in 0..len {
        let Some(&Node::String(key_str)) = tape.get(*cursor) else {
            key_scratch.truncate(scratch_base);
            return Err(Error::custom("expected an object key"));
        };
        *cursor += 1;
        let val_idx = *cursor;
        let Some(val_node) = tape.get(val_idx) else {
            key_scratch.truncate(scratch_base);
            return Err(Error::custom("unexpected end of JSON tape"));
        };
        let key_id = dictionary.intern_key(key_str).map_err(Error::custom)?;
        // Pack `(key_id, val_idx)` so sorting is a single integer sort and duplicate keys end up
        // in ascending `val_idx` order (last occurrence wins).
        key_scratch.push(((key_id as u64) << 32) | (val_idx as u64));
        *cursor += match val_node {
            Node::Object { count, .. } | Node::Array { count, .. } => *count + 1,
            Node::Static(_) | Node::String(_) => 1,
        };
    }

    let entries = &mut key_scratch[scratch_base..];
    if entries.len() > 1 {
        entries.sort_unstable();
    }
    let mut unique_len = 0;
    for read_idx in 0..entries.len() {
        if read_idx + 1 < entries.len()
            && (entries[read_idx] >> 32) == (entries[read_idx + 1] >> 32)
        {
            continue;
        }
        entries[unique_len] = entries[read_idx];
        unique_len += 1;
    }
    key_scratch.truncate(scratch_base + unique_len);

    let res = write_container(out, TAG_OBJECT, unique_len, |out| {
        for idx in scratch_base..scratch_base + unique_len {
            let packed = key_scratch[idx];
            let key_id = (packed >> 32) as u32;
            out.extend_from_slice(&key_id.to_le_bytes());
            let mut val_cursor = packed as u32 as usize;
            // Mix parent path and `key_id` non-commutatively so `a.b` and `b.a` stay distinct.
            let child_hash = mix64(path_hash.rotate_left(13) ^ (key_id as u64 + 1));
            match tape.get(val_cursor) {
                Some(&Node::Object { len: child_len, .. }) => {
                    if child_len == 0 {
                        // Empty objects contribute no leaves to `structure_acc`, while
                        // `paths_acc` distinguishes them so StoredPathTable registers them.
                        *paths_acc = paths_acc.wrapping_add(child_hash.rotate_left(1));
                    }
                    write_tape_object(
                        tape,
                        &mut val_cursor,
                        dictionary,
                        out,
                        key_scratch,
                        child_hash,
                        structure_acc,
                        paths_acc,
                    )?;
                }
                _ => {
                    *structure_acc = structure_acc.wrapping_add(child_hash);
                    *paths_acc = paths_acc.wrapping_add(child_hash);
                    write_tape_value(tape, &mut val_cursor, dictionary, out, key_scratch)?;
                }
            }
        }
        Ok(())
    });
    key_scratch.truncate(scratch_base);
    res
}

fn write_tape_value<'a>(
    tape: &[Node<'a>],
    cursor: &mut usize,
    dictionary: &mut ByteDictionary,
    out: &mut Vec<u8>,
    key_scratch: &mut Vec<u64>,
) -> serde_json::Result<()> {
    let Some(&node) = tape.get(*cursor) else {
        return Err(Error::custom("unexpected end of JSON tape"));
    };
    match node {
        Node::String(text) => {
            *cursor += 1;
            write_string(dictionary, out, text)
        }
        Node::Static(static_node) => {
            *cursor += 1;
            match static_node {
                StaticNode::Null => out.push(TAG_NULL),
                StaticNode::Bool(false) => out.push(TAG_FALSE),
                StaticNode::Bool(true) => out.push(TAG_TRUE),
                StaticNode::I64(val) => {
                    out.push(TAG_I64);
                    out.extend_from_slice(&val.to_le_bytes());
                }
                StaticNode::U64(val) => {
                    out.push(TAG_U64);
                    out.extend_from_slice(&val.to_le_bytes());
                }
                StaticNode::F64(val) => {
                    out.push(TAG_F64);
                    out.extend_from_slice(&val.to_le_bytes());
                }
            }
            Ok(())
        }
        Node::Array { len, .. } => {
            *cursor += 1;
            write_container(out, TAG_ARRAY, len, |out| {
                for _ in 0..len {
                    write_tape_value(tape, cursor, dictionary, out, key_scratch)?;
                }
                Ok(())
            })
        }
        Node::Object { .. } => {
            // Objects inside arrays are treated as opaque leaves for structure/path hashing.
            let mut ignored_structure = 0u64;
            let mut ignored_paths = 0u64;
            write_tape_object(
                tape,
                cursor,
                dictionary,
                out,
                key_scratch,
                0,
                &mut ignored_structure,
                &mut ignored_paths,
            )
        }
    }
}
