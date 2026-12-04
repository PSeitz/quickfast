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

use rustc_hash::{FxHashMap, FxHashSet};
use tantivy::schema::{Field, Schema};
use tantivy::store::dict_encoded::encode_path_segment;

use super::tantivy_document::{
    Binding, DynamicChild, DynamicEntry, FieldBindings, next_dynamic_entry,
};
use super::{ByteDictionary, QuickwitObject, QuickwitValue, decode_value};

const UNSET_PATH_ID: u32 = u32::MAX;

#[inline]
fn pack_child_key(parent_path_id: u32, key_id: u32) -> u64 {
    ((parent_path_id as u64) << 32) | (key_id as u64)
}

/// Flattened stored path table shared across all documents in one [`QuickwitDocData`].
///
/// Maps top-level stored schema fields and nested `(parent_path_id, key_id)` pairs to dense
/// `u32` `path_id`s whose byte representation is a length-prefixed UTF-8 segment sequence
/// matching `tantivy::store::dict_encoded::encode_path_segment`.
#[derive(Debug, Default)]
pub(crate) struct StoredPathTable {
    bytes: Vec<u8>,
    ranges: Vec<(u32, u32)>,
    field_to_path: Vec<u32>,
    children: FxHashMap<u64, u32>,
    seen_paths_hashes: FxHashSet<u64>,
}

impl StoredPathTable {
    #[inline]
    pub(crate) fn get(&self, path_id: u32) -> Option<&[u8]> {
        let &(start, end) = self.ranges.get(path_id as usize)?;
        Some(&self.bytes[start as usize..end as usize])
    }

    #[inline]
    pub(crate) fn lookup_field(&self, field: Field) -> Option<u32> {
        let id = *self.field_to_path.get(field.field_id() as usize)?;
        (id != UNSET_PATH_ID).then_some(id)
    }

    #[inline]
    pub(crate) fn lookup_child(&self, parent_path_id: u32, key_id: u32) -> Option<u32> {
        self.children
            .get(&pack_child_key(parent_path_id, key_id))
            .copied()
    }

    pub(crate) fn mem_usage(&self) -> usize {
        self.bytes.capacity()
            + self.ranges.capacity() * std::mem::size_of::<(u32, u32)>()
            + self.field_to_path.capacity() * std::mem::size_of::<u32>()
            + self.children.capacity() * (std::mem::size_of::<(u64, u32)>() + 1)
            + self.seen_paths_hashes.capacity() * (std::mem::size_of::<u64>() + 1)
    }

    pub(crate) fn clear(&mut self) {
        self.bytes.clear();
        self.ranges.clear();
        self.field_to_path.clear();
        self.children.clear();
        self.seen_paths_hashes.clear();
    }

    /// Registers all stored top-level and nested JSON paths referenced by `bindings`.
    ///
    /// Skips re-walking documents whose `paths_hash` has already been registered in this flush
    /// window. In the negligible event of a 64-bit hash collision, `lookup_child` returns `None`
    /// and `QuickwitDoc::for_each_stored_path` falls back cleanly to generic serialization.
    pub(crate) fn register_doc(
        &mut self,
        paths_hash: u64,
        doc_nodes: &[u8],
        bindings: &FieldBindings,
        dictionary: &ByteDictionary,
        schema: &Schema,
    ) {
        if self.field_to_path.is_empty() {
            self.field_to_path
                .resize(schema.num_fields(), UNSET_PATH_ID);
            for (field, field_entry) in schema.fields() {
                if field_entry.is_stored() {
                    let path_id = self.ranges.len() as u32;
                    let start = self.bytes.len() as u32;
                    encode_path_segment(&mut self.bytes, field_entry.name());
                    self.ranges.push((start, self.bytes.len() as u32));
                    self.field_to_path[field.field_id() as usize] = path_id;
                }
            }
        }
        if !self.seen_paths_hashes.insert(paths_hash) {
            return;
        }
        for group in bindings.values.chunk_by(|a, b| a.0 == b.0) {
            if let [(field, binding)] = group
                && let Some(field_path_id) = self.lookup_field(*field)
            {
                match *binding {
                    Binding::Dynamic => {
                        self.register_dynamic_entries(
                            field_path_id,
                            &bindings.dynamic,
                            doc_nodes,
                            dictionary,
                        );
                    }
                    Binding::Original { offset, .. } => {
                        let (value, _) = decode_value(&doc_nodes[offset as usize..], offset);
                        if let QuickwitValue::Object(object) = value {
                            self.register_object(field_path_id, object, dictionary);
                        }
                    }
                    Binding::Computed(_) => {}
                }
            }
        }
    }

    #[inline]
    fn intern_child(
        &mut self,
        parent_path_id: u32,
        key_id: u32,
        dictionary: &ByteDictionary,
    ) -> u32 {
        let packed = pack_child_key(parent_path_id, key_id);
        if let Some(&existing) = self.children.get(&packed) {
            return existing;
        }
        let path_id = self.ranges.len() as u32;
        let (parent_start, parent_end) = self.ranges[parent_path_id as usize];
        let start = self.bytes.len() as u32;
        self.bytes
            .extend_from_within(parent_start as usize..parent_end as usize);
        encode_path_segment(&mut self.bytes, dictionary.get_str(key_id));
        let end = self.bytes.len() as u32;
        self.ranges.push((start, end));
        self.children.insert(packed, path_id);
        path_id
    }

    fn register_object(
        &mut self,
        parent_path_id: u32,
        object: QuickwitObject<'_>,
        dictionary: &ByteDictionary,
    ) {
        for (key_id, value) in object.iter_ids() {
            let child_path_id = self.intern_child(parent_path_id, key_id, dictionary);
            if let QuickwitValue::Object(child_obj) = value {
                self.register_object(child_path_id, child_obj, dictionary);
            }
        }
    }

    fn register_dynamic_entries<'a>(
        &mut self,
        parent_path_id: u32,
        mut entries: &'a [DynamicEntry],
        doc_nodes: &'a [u8],
        dictionary: &ByteDictionary,
    ) {
        while let Some((key_id, child)) = next_dynamic_entry(&mut entries, doc_nodes) {
            let child_path_id = self.intern_child(parent_path_id, key_id, dictionary);
            match child {
                DynamicChild::Value(QuickwitValue::Object(child_obj)) => {
                    self.register_object(child_path_id, child_obj, dictionary);
                }
                DynamicChild::Value(_) => {}
                DynamicChild::Partial(children) => {
                    self.register_dynamic_entries(child_path_id, children, doc_nodes, dictionary);
                }
            }
        }
    }
}
