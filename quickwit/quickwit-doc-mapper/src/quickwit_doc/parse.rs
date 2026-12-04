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
    ByteDictionary, MappedDoc, QuickwitDocData, TAG_ARRAY, TAG_F64, TAG_FALSE, TAG_I64, TAG_NULL,
    TAG_OBJECT, TAG_STRING, TAG_TRUE, TAG_U64, write_len_prefixed,
};
use crate::doc_mapper::Partition;
use crate::{DocMapper, DocParsingError};

// The input length stays outside the result so rejected documents count towards byte metrics.
type PendingMappedEntry = (usize, Result<(Partition, MappedDoc), DocParsingError>);

#[derive(Clone, Copy, Debug)]
pub(super) struct ParsedDoc {
    pub(super) original_len: usize,
    pub(super) doc_slice: SlabSlice,
    pub(super) structure_hash: u64,
    pub(super) paths_hash: u64,
}

/// Parses and maps JSON documents into one flat byte buffer with a shared dictionary.
pub struct QuickwitDocBatch {
    pub(super) data: QuickwitDocData,
    pub(super) docs: Vec<ParsedDoc>,
    json_scratch: Vec<u8>,
    node_scratch: Vec<u8>,
    simd_buffers: Buffers,
    tape: Tape<'static>,
    key_scratch: Vec<u64>,
    prev_key_ids: Vec<u32>,
}

impl Default for QuickwitDocBatch {
    fn default() -> Self {
        Self {
            data: QuickwitDocData::default(),
            docs: Vec::new(),
            json_scratch: Vec::new(),
            node_scratch: Vec::new(),
            simd_buffers: Buffers::default(),
            tape: Tape(Vec::new()),
            key_scratch: Vec::new(),
            prev_key_ids: Vec::new(),
        }
    }
}

impl QuickwitDocBatch {
    /// Appends a JSON object from bytes. Only whitespace may follow the object.
    pub fn parse(&mut self, input: &[u8]) -> serde_json::Result<()> {
        self.json_scratch.clear();
        self.json_scratch.reserve(input.len() + INPUT_PADDING);
        self.json_scratch.extend_from_slice(input);
        self.parse_scratch(input.len(), input.len())
    }

    /// Serializes a JSON object value into the batch scratch buffer and parses it.
    pub fn push_serialize(
        &mut self,
        value: &impl Serialize,
        original_len: usize,
    ) -> serde_json::Result<()> {
        self.json_scratch.clear();
        serde_json::to_writer(&mut self.json_scratch, value)?;
        self.parse_scratch(self.json_scratch.len(), original_len)
    }

    /// Appends a document with a single `plain_text` field, retaining the UTF-8 byte length.
    pub fn push_plain_text(&mut self, text: &str) {
        self.node_scratch.clear();
        let key = self.data.dictionary.intern_key("plain_text");
        let body_len_pos = begin_container(&mut self.node_scratch, TAG_OBJECT, 1);
        self.node_scratch.extend_from_slice(&key.to_le_bytes());
        self.node_scratch.push(TAG_STRING);
        write_len_prefixed(&mut self.node_scratch, text.as_bytes());
        finish_container(&mut self.node_scratch, body_len_pos);
        let hash = child_path_hash(0, key);
        let doc_slice = self.data.nodes.append(&self.node_scratch);
        self.docs.push(ParsedDoc {
            original_len: text.len(),
            doc_slice,
            structure_hash: hash,
            paths_hash: hash,
        });
    }

    fn parse_scratch(&mut self, json_len: usize, original_len: usize) -> serde_json::Result<()> {
        self.json_scratch.resize(json_len + INPUT_PADDING, 0);
        let mut tape = std::mem::replace(&mut self.tape, Tape(Vec::new())).reset();
        let encoded = fill_tape_padded(
            &mut self.json_scratch,
            json_len,
            &mut self.simd_buffers,
            &mut tape,
        )
        .map_err(Error::custom)
        .and_then(|()| {
            let Some(&Node::Object { len, .. }) = tape.0.first() else {
                return Err(Error::custom("expected an object"));
            };
            self.node_scratch.clear();
            self.key_scratch.clear();
            let mut encoder = TapeEncoder {
                tape: &tape.0,
                dictionary: &mut self.data.dictionary,
                out: &mut self.node_scratch,
                keys: &mut self.key_scratch,
                prev_key_ids: &mut self.prev_key_ids,
                key_pos: 0,
                structure_hash: 0,
                paths_hash: 0,
            };
            encoder.write_object(&mut 1, len, Some(0));
            Ok((encoder.structure_hash, encoder.paths_hash))
        });
        self.tape = tape.reset();
        let (structure_hash, paths_hash) = encoded?;
        let doc_slice = self.data.nodes.append(&self.node_scratch);
        self.docs.push(ParsedDoc {
            original_len,
            doc_slice,
            structure_hash,
            paths_hash,
        });
        Ok(())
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
        for parsed in self.docs.drain(..) {
            let result = mapper
                .map_quickwit_doc(
                    parsed.doc_slice,
                    parsed.paths_hash,
                    parsed.original_len as u64,
                    &mut self.data,
                )
                .map(|(partition, bindings)| {
                    (
                        partition,
                        MappedDoc {
                            doc_slice: parsed.doc_slice,
                            structure_hash: parsed.structure_hash,
                            bindings,
                        },
                    )
                });
            results.push((parsed.original_len, result));
        }
        results
    }

    /// Takes the accumulated [`QuickwitDocData`], resetting the internal dictionary and node
    /// buffer for the next indexing window while retaining parser scratch buffers.
    pub fn take_data(&mut self) -> Arc<QuickwitDocData> {
        self.prev_key_ids.clear();
        Arc::new(std::mem::take(&mut self.data))
    }

    /// Reclaims allocations from a finalized [`QuickwitDocData`] when no other references remain.
    pub fn recycle_data(&mut self, data: Arc<QuickwitDocData>) {
        if let Ok(mut data) = Arc::try_unwrap(data) {
            data.clear();
            self.data = data;
        }
    }
}

struct TapeEncoder<'a, 'b> {
    tape: &'b [Node<'a>],
    dictionary: &'b mut ByteDictionary,
    out: &'b mut Vec<u8>,
    keys: &'b mut Vec<u64>,
    prev_key_ids: &'b mut Vec<u32>,
    key_pos: usize,
    structure_hash: u64,
    paths_hash: u64,
}

impl<'a> TapeEncoder<'a, '_> {
    #[inline]
    fn intern_key(&mut self, key_str: &str) -> u32 {
        let pos = self.key_pos;
        self.key_pos = pos + 1;
        if let Some(&pred_id) = self.prev_key_ids.get(pos)
            && self.dictionary.get_bytes(pred_id) == key_str.as_bytes()
        {
            return pred_id;
        }
        let id = self.dictionary.intern_key(key_str);
        if pos < self.prev_key_ids.len() {
            self.prev_key_ids[pos] = id;
        } else {
            self.prev_key_ids.push(id);
        }
        id
    }

    fn write_object(&mut self, cursor: &mut usize, len: usize, path_hash: Option<u64>) {
        let scratch_base = self.keys.len();
        let mut strictly_sorted = true;
        let mut prev_key_id = 0u32;
        for idx in 0..len {
            let Node::String(key_str) = self.tape[*cursor] else {
                unreachable!("simd_json object key must be a string");
            };
            *cursor += 1;
            let val_idx = *cursor;
            let key_id = self.intern_key(key_str);
            if idx > 0 && key_id <= prev_key_id {
                strictly_sorted = false;
            }
            prev_key_id = key_id;
            // Pack `(key_id, val_idx)` so sorting is a single integer sort and duplicate keys end
            // up in ascending `val_idx` order (last occurrence wins).
            self.keys.push(((key_id as u64) << 32) | (val_idx as u64));
            *cursor += match self.tape[val_idx] {
                Node::Object { count, .. } | Node::Array { count, .. } => count + 1,
                Node::Static(_) | Node::String(_) => 1,
            };
        }

        let unique_len = if strictly_sorted {
            len
        } else {
            let entries = &mut self.keys[scratch_base..];
            entries.sort_unstable();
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
            self.keys.truncate(scratch_base + unique_len);
            unique_len
        };

        let body_len_pos = begin_container(self.out, TAG_OBJECT, unique_len);
        for idx in scratch_base..scratch_base + unique_len {
            let packed = self.keys[idx];
            let key_id = (packed >> 32) as u32;
            let mut val_cursor = packed as u32 as usize;
            self.out.extend_from_slice(&key_id.to_le_bytes());

            let child_hash = path_hash.map(|parent| child_path_hash(parent, key_id));
            if let Node::Object { len: child_len, .. } = self.tape[val_cursor] {
                if child_len == 0
                    && let Some(hash) = child_hash
                {
                    // Empty objects contribute no leaves to `structure_hash`, while
                    // `paths_hash` distinguishes them so StoredPathTable registers them.
                    self.paths_hash = self.paths_hash.wrapping_add(hash.rotate_left(1));
                }
                val_cursor += 1;
                self.write_object(&mut val_cursor, child_len, child_hash);
            } else {
                if let Some(hash) = child_hash {
                    self.structure_hash = self.structure_hash.wrapping_add(hash);
                    self.paths_hash = self.paths_hash.wrapping_add(hash);
                }
                self.write_value(&mut val_cursor);
            }
        }
        self.keys.truncate(scratch_base);
        finish_container(self.out, body_len_pos);
    }

    fn write_value(&mut self, cursor: &mut usize) {
        let node = self.tape[*cursor];
        match node {
            Node::String(text) => {
                *cursor += 1;
                self.out.push(TAG_STRING);
                write_len_prefixed(self.out, text.as_bytes());
            }
            Node::Static(static_node) => {
                *cursor += 1;
                match static_node {
                    StaticNode::Null => self.out.push(TAG_NULL),
                    StaticNode::Bool(false) => self.out.push(TAG_FALSE),
                    StaticNode::Bool(true) => self.out.push(TAG_TRUE),
                    StaticNode::I64(val) => {
                        self.out.push(TAG_I64);
                        self.out.extend_from_slice(&val.to_le_bytes());
                    }
                    StaticNode::U64(val) => {
                        self.out.push(TAG_U64);
                        self.out.extend_from_slice(&val.to_le_bytes());
                    }
                    StaticNode::F64(val) => {
                        self.out.push(TAG_F64);
                        self.out.extend_from_slice(&val.to_le_bytes());
                    }
                }
            }
            Node::Array { len, .. } => {
                *cursor += 1;
                let body_len_pos = begin_container(self.out, TAG_ARRAY, len);
                for _ in 0..len {
                    self.write_value(cursor);
                }
                finish_container(self.out, body_len_pos);
            }
            // Objects inside arrays are opaque leaves for structure/path hashing.
            Node::Object { len, .. } => {
                *cursor += 1;
                self.write_object(cursor, len, None);
            }
        }
    }
}

#[inline]
fn child_path_hash(parent_hash: u64, key_id: u32) -> u64 {
    // Mix parent path and `key_id` non-commutatively so `a.b` and `b.a` stay distinct.
    let mut value = parent_hash.rotate_left(13) ^ (key_id as u64 + 1);
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[inline]
fn begin_container(out: &mut Vec<u8>, tag: u8, len: usize) -> usize {
    out.push(tag);
    out.extend_from_slice(&(len as u32).to_le_bytes());
    let body_len_pos = out.len();
    out.extend_from_slice(&0u32.to_le_bytes());
    body_len_pos
}

#[inline]
fn finish_container(out: &mut [u8], body_len_pos: usize) {
    let body_len = (out.len() - (body_len_pos + 4)) as u32;
    out[body_len_pos..body_len_pos + 4].copy_from_slice(&body_len.to_le_bytes());
}
