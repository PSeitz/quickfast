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

use super::dictionary::SlabSlice;
use super::json_scan::{parse_number, scan_string_stop, unescape_string};
use super::{
    ByteDictionary, MappedDoc, QuickwitDocData, TAG_ARRAY, TAG_FALSE, TAG_NULL, TAG_OBJECT,
    TAG_STRING, TAG_TRUE, decode_value, read_u32, value_encoded_len, write_len_prefixed,
};
use crate::doc_mapper::{MappingKeyCache, Partition};
use crate::{DocMapper, DocParsingError};

const MAX_JSON_DEPTH: usize = 1024;
const INLINE_DEPTH_BITS: usize = 64;

// The input length stays outside the result so rejected documents count towards byte metrics.
type PendingMappedEntry = (usize, Result<(Partition, MappedDoc), DocParsingError>);

#[derive(Clone, Copy, Debug)]
pub(super) struct ParsedDoc {
    pub(super) original_len: usize,
    pub(super) doc_slice: SlabSlice,
    pub(super) structure_hash: u64,
    pub(super) paths_hash: u64,
}

/// Parses and maps JSON documents directly into one flat byte buffer with a shared dictionary.
#[derive(Default)]
pub struct QuickwitDocBatch {
    pub(super) data: QuickwitDocData,
    pub(super) docs: Vec<ParsedDoc>,
    serialize_scratch: Vec<u8>,
    node_scratch: Vec<u8>,
    str_scratch: Vec<u8>,
    prev_key_ids: Vec<u32>,
    active_key_depths: Vec<u64>,
    obj_keys: Vec<u32>,
    mapping_cache: MappingKeyCache,
    path_scratch: Vec<u32>,
}

impl QuickwitDocBatch {
    /// Appends a JSON object directly from UTF-8 bytes without copying into a scratch buffer.
    /// Only JSON whitespace may follow the object.
    pub fn parse(&mut self, input: &[u8]) -> serde_json::Result<()> {
        self.parse_bytes(input, input.len())
    }

    /// Serializes a JSON object value into a scratch buffer and parses it.
    pub fn push_serialize(
        &mut self,
        value: &impl Serialize,
        original_len: usize,
    ) -> serde_json::Result<()> {
        self.serialize_scratch.clear();
        serde_json::to_writer(&mut self.serialize_scratch, value)?;
        let serialized = std::mem::take(&mut self.serialize_scratch);
        let result = self.parse_bytes(&serialized, original_len);
        self.serialize_scratch = serialized;
        result
    }

    /// Appends a document with a single `plain_text` field, retaining the UTF-8 byte length.
    pub fn push_plain_text(&mut self, text: &str) {
        self.node_scratch.clear();
        let key = self.data.dictionary.intern_key("plain_text");
        let body_len_pos = begin_container(&mut self.node_scratch, TAG_OBJECT, 1);
        self.node_scratch.extend_from_slice(&key.to_le_bytes());
        self.node_scratch.push(TAG_STRING);
        write_len_prefixed(&mut self.node_scratch, text.as_bytes());
        finish_container(&mut self.node_scratch, body_len_pos, 1);
        let hash = child_path_hash(0, key);
        let doc_slice = self.data.nodes.append(&self.node_scratch);
        self.docs.push(ParsedDoc {
            original_len: text.len(),
            doc_slice,
            structure_hash: hash,
            paths_hash: hash,
        });
    }

    fn parse_bytes(&mut self, input: &[u8], original_len: usize) -> serde_json::Result<()> {
        simdutf8::basic::from_utf8(input).map_err(Error::custom)?;
        let dict_checkpoint = self.data.dictionary.checkpoint();
        self.node_scratch.clear();
        self.node_scratch.reserve(input.len() + 64);
        self.obj_keys.clear();
        let mut parser = DirectJsonParser {
            input,
            pos: 0,
            dictionary: &mut self.data.dictionary,
            out: &mut self.node_scratch,
            str_scratch: &mut self.str_scratch,
            prev_key_ids: &mut self.prev_key_ids,
            active_key_depths: &mut self.active_key_depths,
            obj_keys: &mut self.obj_keys,
            key_pos: 0,
            structure_hash: 0,
            paths_hash: 0,
        };
        if let Err(err) = parser.parse_root_object() {
            // Roll back any keys interned and depth bits set before the parse error.
            self.data.dictionary.rollback(dict_checkpoint);
            self.prev_key_ids.clear();
            self.active_key_depths.fill(0);
            self.obj_keys.clear();
            return Err(err);
        }
        let structure_hash = parser.structure_hash;
        let paths_hash = parser.paths_hash;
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
                    &mut self.mapping_cache,
                    &mut self.path_scratch,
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
        self.active_key_depths.clear();
        self.mapping_cache.clear();
        Arc::new(std::mem::take(&mut self.data))
    }
}

struct DirectJsonParser<'a, 'b> {
    input: &'a [u8],
    pos: usize,
    dictionary: &'b mut ByteDictionary,
    out: &'b mut Vec<u8>,
    str_scratch: &'b mut Vec<u8>,
    prev_key_ids: &'b mut Vec<u32>,
    active_key_depths: &'b mut Vec<u64>,
    obj_keys: &'b mut Vec<u32>,
    key_pos: usize,
    structure_hash: u64,
    paths_hash: u64,
}

impl<'a> DirectJsonParser<'a, '_> {
    fn parse_root_object(&mut self) -> serde_json::Result<()> {
        self.skip_ws();
        if self.peek() != Some(b'{') {
            return Err(Error::custom("expected an object"));
        }
        self.pos += 1;
        self.parse_object_body(0, Some(0))?;
        self.skip_ws();
        if self.pos != self.input.len() {
            return Err(Error::custom("trailing characters"));
        }
        Ok(())
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.input.get(self.pos).copied()
    }

    #[inline]
    fn skip_ws(&mut self) {
        if let Some(&byte) = self.input.get(self.pos)
            && byte > b' '
        {
            return;
        }
        while let Some(&byte) = self.input.get(self.pos) {
            if matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn parse_object_body(
        &mut self,
        depth: usize,
        path_hash: Option<u64>,
    ) -> serde_json::Result<()> {
        if depth >= MAX_JSON_DEPTH {
            return Err(Error::custom("recursion limit exceeded"));
        }
        let body_len_pos = begin_container(self.out, TAG_OBJECT, 0);
        let entries_start = self.out.len();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            finish_container(self.out, body_len_pos, 0);
            return Ok(());
        }

        let keys_base = self.obj_keys.len();
        let saved_structure_hash = self.structure_hash;
        let saved_paths_hash = self.paths_hash;
        let mut entry_count = 0usize;
        let mut has_duplicates = false;

        loop {
            if self.peek() != Some(b'"') {
                return Err(Error::custom("expected object key string"));
            }
            let key_id = self.parse_key_and_intern()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(Error::custom("expected ':' after object key"));
            }
            self.pos += 1;
            self.skip_ws();

            if self.mark_key_seen(key_id, depth, keys_base) {
                has_duplicates = true;
            }
            entry_count += 1;

            self.out.extend_from_slice(&key_id.to_le_bytes());
            let child_hash = path_hash.map(|parent| child_path_hash(parent, key_id));
            if self.peek() == Some(b'{') {
                self.pos += 1;
                let child_start = self.out.len();
                self.parse_object_body(depth + 1, child_hash)?;
                if let Some(hash) = child_hash
                    && read_u32(&self.out[child_start + 1..]) == 0
                {
                    // Empty objects contribute no leaves to `structure_hash`, while
                    // `paths_hash` distinguishes them so StoredPathTable registers them.
                    self.paths_hash = self.paths_hash.wrapping_add(hash.rotate_left(1));
                }
            } else {
                if let Some(hash) = child_hash {
                    self.structure_hash = self.structure_hash.wrapping_add(hash);
                    self.paths_hash = self.paths_hash.wrapping_add(hash);
                }
                self.parse_value(depth + 1)?;
            }

            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                    self.skip_ws();
                }
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(Error::custom("expected ',' or '}' in object")),
            }
        }

        self.unmark_keys(depth, keys_base);

        let unique_len = if has_duplicates {
            let unique_len = deduplicate_object_entries(self.out, entries_start);
            if let Some(parent_hash) = path_hash {
                self.structure_hash = saved_structure_hash;
                self.paths_hash = saved_paths_hash;
                recompute_object_hashes(
                    &self.out[entries_start..],
                    parent_hash,
                    &mut self.structure_hash,
                    &mut self.paths_hash,
                );
            }
            unique_len
        } else {
            entry_count
        };

        finish_container(self.out, body_len_pos, unique_len);
        Ok(())
    }

    #[inline]
    fn mark_key_seen(&mut self, key_id: u32, depth: usize, keys_base: usize) -> bool {
        if depth < INLINE_DEPTH_BITS {
            let slot_idx = key_id as usize;
            if slot_idx >= self.active_key_depths.len() {
                self.active_key_depths.resize(slot_idx + 1, 0);
            }
            let bit = 1u64 << depth;
            if self.active_key_depths[slot_idx] & bit != 0 {
                return true;
            }
            self.active_key_depths[slot_idx] |= bit;
            self.obj_keys.push(key_id);
            false
        } else {
            if self.obj_keys[keys_base..].contains(&key_id) {
                return true;
            }
            self.obj_keys.push(key_id);
            false
        }
    }

    #[inline]
    fn unmark_keys(&mut self, depth: usize, keys_base: usize) {
        if depth < INLINE_DEPTH_BITS {
            let clear_mask = !(1u64 << depth);
            for &key_id in &self.obj_keys[keys_base..] {
                self.active_key_depths[key_id as usize] &= clear_mask;
            }
        }
        self.obj_keys.truncate(keys_base);
    }

    #[inline]
    fn parse_key_and_intern(&mut self) -> serde_json::Result<u32> {
        let start = self.pos + 1;
        let key_pos = self.key_pos;
        self.key_pos = key_pos + 1;
        // Fast path: `prev_key_ids` only caches keys parsed without escapes, so their stored
        // bytes contain no `"`, `\`, or `< 0x20` control bytes. An exact byte match followed
        // by `"` therefore validates and interns the key without scanning.
        if let Some(&pred_id) = self.prev_key_ids.get(key_pos) {
            let pred_bytes = self.dictionary.get_bytes(pred_id);
            let end = start + pred_bytes.len();
            if end < self.input.len()
                && self.input[end] == b'"'
                && &self.input[start..end] == pred_bytes
            {
                self.pos = end + 1;
                return Ok(pred_id);
            }
        }
        let stop = scan_string_stop(self.input, start);
        if stop < self.input.len() && self.input[stop] == b'"' {
            self.pos = stop + 1;
            // SAFETY: `self.input` was validated as UTF-8 up front, and `"` is ASCII.
            let key_str = unsafe { std::str::from_utf8_unchecked(&self.input[start..stop]) };
            let id = self.dictionary.intern_key(key_str);
            if key_pos < self.prev_key_ids.len() {
                self.prev_key_ids[key_pos] = id;
            } else if key_pos == self.prev_key_ids.len() {
                self.prev_key_ids.push(id);
            }
            return Ok(id);
        }
        self.pos = unescape_string(self.input, start, stop, self.str_scratch)?;
        // SAFETY: `unescape_string` only appends valid UTF-8 bytes.
        let key_str = unsafe { std::str::from_utf8_unchecked(self.str_scratch) };
        Ok(self.dictionary.intern_key(key_str))
    }

    fn parse_value(&mut self, depth: usize) -> serde_json::Result<()> {
        let Some(byte) = self.peek() else {
            return Err(Error::custom("unexpected end of JSON input"));
        };
        match byte {
            b'"' => self.parse_string_value(),
            b'{' => {
                self.pos += 1;
                // Objects inside arrays are opaque leaves for structure/path hashing.
                self.parse_object_body(depth, None)
            }
            b'[' => self.parse_array(depth),
            b't' => self.parse_literal(b"true", TAG_TRUE),
            b'f' => self.parse_literal(b"false", TAG_FALSE),
            b'n' => self.parse_literal(b"null", TAG_NULL),
            b'-' | b'0'..=b'9' => parse_number(self.input, &mut self.pos, self.out),
            _ => Err(Error::custom("unexpected token in JSON value")),
        }
    }

    #[inline]
    fn parse_string_value(&mut self) -> serde_json::Result<()> {
        let start = self.pos + 1;
        let stop = scan_string_stop(self.input, start);
        if stop < self.input.len() && self.input[stop] == b'"' {
            self.pos = stop + 1;
            self.out.push(TAG_STRING);
            write_len_prefixed(self.out, &self.input[start..stop]);
            return Ok(());
        }
        self.pos = unescape_string(self.input, start, stop, self.str_scratch)?;
        self.out.push(TAG_STRING);
        write_len_prefixed(self.out, self.str_scratch);
        Ok(())
    }

    fn parse_array(&mut self, depth: usize) -> serde_json::Result<()> {
        if depth >= MAX_JSON_DEPTH {
            return Err(Error::custom("recursion limit exceeded"));
        }
        self.pos += 1;
        let body_len_pos = begin_container(self.out, TAG_ARRAY, 0);
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            finish_container(self.out, body_len_pos, 0);
            return Ok(());
        }
        let mut len = 0usize;
        loop {
            self.parse_value(depth + 1)?;
            len += 1;
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                    self.skip_ws();
                }
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(Error::custom("expected ',' or ']' in array")),
            }
        }
        finish_container(self.out, body_len_pos, len);
        Ok(())
    }

    #[inline]
    fn parse_literal(&mut self, expected: &[u8], tag: u8) -> serde_json::Result<()> {
        if self.input.get(self.pos..self.pos + expected.len()) == Some(expected) {
            self.pos += expected.len();
            self.out.push(tag);
            Ok(())
        } else {
            Err(Error::custom("invalid literal"))
        }
    }
}

/// Deduplicates object entries in `out[entries_start..]` keeping the last value for each
/// `key_id` at the key's first-seen position.
#[cold]
fn deduplicate_object_entries(out: &mut Vec<u8>, entries_start: usize) -> usize {
    let raw = out[entries_start..].to_vec();
    let mut spans: Vec<(u32, usize, usize)> = Vec::new();
    let mut cursor = 0usize;
    while cursor < raw.len() {
        let key_id = read_u32(&raw[cursor..]);
        let step = 4 + value_encoded_len(&raw[cursor + 4..]);
        if let Some(existing) = spans.iter_mut().find(|(id, _, _)| *id == key_id) {
            existing.1 = cursor;
            existing.2 = cursor + step;
        } else {
            spans.push((key_id, cursor, cursor + step));
        }
        cursor += step;
    }
    out.truncate(entries_start);
    for &(_, start, end) in &spans {
        out.extend_from_slice(&raw[start..end]);
    }
    spans.len()
}

#[cold]
fn recompute_object_hashes(
    mut body: &[u8],
    parent_hash: u64,
    structure_hash: &mut u64,
    paths_hash: &mut u64,
) {
    while !body.is_empty() {
        let key_id = read_u32(body);
        let child_hash = child_path_hash(parent_hash, key_id);
        let (value, value_len) = decode_value(&body[4..], 0);
        match value {
            super::QuickwitValue::Object(child) => {
                if child.len() == 0 {
                    *paths_hash = paths_hash.wrapping_add(child_hash.rotate_left(1));
                } else {
                    recompute_object_hashes(
                        child.raw_parts().0,
                        child_hash,
                        structure_hash,
                        paths_hash,
                    );
                }
            }
            _ => {
                *structure_hash = structure_hash.wrapping_add(child_hash);
                *paths_hash = paths_hash.wrapping_add(child_hash);
            }
        }
        body = &body[4 + value_len..];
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
fn finish_container(out: &mut [u8], body_len_pos: usize, len: usize) {
    let body_len = (out.len() - (body_len_pos + 4)) as u32;
    out[body_len_pos - 4..body_len_pos].copy_from_slice(&(len as u32).to_le_bytes());
    out[body_len_pos..body_len_pos + 4].copy_from_slice(&body_len.to_le_bytes());
}
