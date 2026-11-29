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

use std::slice;

use tantivy::schema::document::{PathItem, ReferenceValue, ReferenceValueLeaf};
use tantivy::schema::{Document, Field, Schema, Value};
use tantivy::time::format_description::well_known::Rfc3339;
use tantivy::time::{OffsetDateTime, UtcOffset};

use super::stored_paths::StoredPathTable;
use super::{
    ByteDictionary, QuickwitArray, QuickwitDoc, QuickwitLeafValue, QuickwitObject, QuickwitValue,
    decode_value, read_u32,
};

/// Tantivy fields bound to original offsets, converted values, or the dynamic projection.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct FieldBindings {
    values: Vec<(Field, Binding)>,
    dynamic: Vec<DynamicEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum ComputedLeaf {
    I64(i64),
    U64(u64),
    F64(f64),
    DateTime(tantivy::DateTime),
    Bytes(u32),
    IpAddr(u32),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Binding {
    Original { offset: u32, is_json: bool },
    Dynamic,
    I64(i64),
    U64(u64),
    F64(f64),
    DateTime(tantivy::DateTime),
    Bytes(u32),
    IpAddr(u32),
}

impl Binding {
    #[inline]
    fn from_computed(value: ComputedLeaf) -> Self {
        match value {
            ComputedLeaf::I64(v) => Self::I64(v),
            ComputedLeaf::U64(v) => Self::U64(v),
            ComputedLeaf::F64(v) => Self::F64(v),
            ComputedLeaf::DateTime(v) => Self::DateTime(v),
            ComputedLeaf::Bytes(id) => Self::Bytes(id),
            ComputedLeaf::IpAddr(id) => Self::IpAddr(id),
        }
    }

    #[inline]
    fn computed_leaf(self) -> QuickwitLeafValue<'static> {
        match self {
            Self::I64(v) => QuickwitLeafValue::I64(v),
            Self::U64(v) => QuickwitLeafValue::U64(v),
            Self::F64(v) => QuickwitLeafValue::F64(v),
            Self::DateTime(v) => QuickwitLeafValue::DateTime(v),
            Self::Bytes(id) => QuickwitLeafValue::Bytes(id),
            Self::IpAddr(id) => QuickwitLeafValue::IpAddr(id),
            Self::Original { .. } | Self::Dynamic => {
                unreachable!("non-computed binding passed to computed_leaf")
            }
        }
    }
}

/// Pre-order entry describing a `_dynamic` projection over `BatchData::nodes`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DynamicEntry {
    /// Whole `(key_id, value)` starting at `entry_offset` in `BatchData::nodes`.
    Whole(u32),
    /// `(key_id, partial_object)` whose children occupy the next `subtree_len` entries.
    PartialObject { key_id: u32, subtree_len: u32 },
}

impl FieldBindings {
    #[inline]
    pub(crate) fn bind(&mut self, field: Field, offset: u32, is_json: bool) {
        self.values
            .push((field, Binding::Original { offset, is_json }));
    }

    #[inline]
    pub(crate) fn bind_computed(&mut self, field: Field, value: ComputedLeaf) {
        self.values.push((field, Binding::from_computed(value)));
    }

    #[inline]
    pub(crate) fn push_dynamic_whole(&mut self, entry_offset: u32) {
        self.dynamic.push(DynamicEntry::Whole(entry_offset));
    }

    #[inline]
    pub(crate) fn begin_dynamic_object(&mut self, key_id: u32) -> usize {
        let index = self.dynamic.len();
        self.dynamic.push(DynamicEntry::PartialObject {
            key_id,
            subtree_len: 0,
        });
        index
    }

    #[inline]
    pub(crate) fn end_dynamic_object(&mut self, header_index: usize) {
        let subtree_len = self.dynamic.len() - header_index - 1;
        if subtree_len == 0 {
            self.dynamic.truncate(header_index);
        } else if let DynamicEntry::PartialObject {
            subtree_len: slot, ..
        } = &mut self.dynamic[header_index]
        {
            *slot = subtree_len as u32;
        }
    }

    pub(crate) fn bind_dynamic(&mut self, field: Field) {
        if !self.dynamic.is_empty() {
            self.values.push((field, Binding::Dynamic));
        }
    }

    pub(crate) fn sort_by_field(&mut self) {
        self.values.sort_by_key(|(field, _)| *field);
    }

    #[inline]
    pub(super) fn values(&self) -> &[(Field, Binding)] {
        &self.values
    }

    #[inline]
    pub(super) fn dynamic(&self) -> &[DynamicEntry] {
        &self.dynamic
    }

    pub(crate) fn mem_usage(&self) -> usize {
        self.values.capacity() * std::mem::size_of::<(Field, Binding)>()
            + self.dynamic.capacity() * std::mem::size_of::<DynamicEntry>()
    }
}

/// Yields Tantivy field IDs and their mapped views of the document.
pub struct MappedFields<'a> {
    nodes: &'a [u8],
    dictionary: &'a ByteDictionary,
    dynamic: &'a [DynamicEntry],
    bindings: slice::Iter<'a, (Field, Binding)>,
}

impl<'a> MappedFields<'a> {
    #[inline]
    pub(crate) fn new(
        nodes: &'a [u8],
        dictionary: &'a ByteDictionary,
        bindings: &'a FieldBindings,
    ) -> Self {
        Self {
            nodes,
            dictionary,
            dynamic: &bindings.dynamic,
            bindings: bindings.values.iter(),
        }
    }
}

impl<'a> Iterator for MappedFields<'a> {
    type Item = (Field, MappedValue<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let &(field, binding) = self.bindings.next()?;
        let view = match binding {
            Binding::Original { offset, is_json } => View::Original {
                nodes: self.nodes,
                offset,
                is_json,
            },
            Binding::Dynamic => View::Dynamic {
                entries: self.dynamic,
                nodes: self.nodes,
            },
            computed => View::Value {
                value: QuickwitValue::Leaf(computed.computed_leaf()),
                is_json: false,
            },
        };
        Some((field, MappedValue::new(view, self.dictionary)))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.bindings.size_hint()
    }
}

impl ExactSizeIterator for MappedFields<'_> {
    #[inline]
    fn len(&self) -> usize {
        self.bindings.len()
    }
}

impl Document for QuickwitDoc {
    type Value<'a> = MappedValue<'a>;
    type FieldsValuesIter<'a> = MappedFields<'a>;

    const FIELDS_SORTED: bool = true;

    fn iter_fields_and_values(&self) -> Self::FieldsValuesIter<'_> {
        MappedFields {
            nodes: self.data.nodes.get(self.doc_slice),
            dictionary: &self.data.dictionary,
            dynamic: &self.bindings.dynamic,
            bindings: self.bindings.values.iter(),
        }
    }

    #[inline]
    fn resolve_stored_path(&self, path_id: u32) -> Option<&[u8]> {
        self.data.stored_paths.get(path_id)
    }

    fn for_each_stored_path(
        &self,
        schema: &Schema,
        emit: &mut impl FnMut(u32, PathItem<'_>),
    ) -> bool {
        let doc_nodes = self.data.nodes.get(self.doc_slice);
        let dictionary = &self.data.dictionary;
        let stored_paths = &self.data.stored_paths;
        let values = self.bindings.values();
        let mut idx = 0;

        while idx < values.len() {
            let field = values[idx].0;
            let mut end = idx + 1;
            while end < values.len() && values[end].0 == field {
                end += 1;
            }
            if !schema.get_field_entry(field).is_stored() {
                idx = end;
                continue;
            }
            let Some(field_path_id) = stored_paths.lookup_field(field) else {
                return false;
            };

            if end - idx > 1 {
                for &(_, binding) in &values[idx..end] {
                    let leaf = match binding {
                        Binding::Original { offset, is_json } => {
                            let (value, _) = decode_value(&doc_nodes[offset as usize..], offset);
                            let QuickwitValue::Leaf(leaf) = value else {
                                return false;
                            };
                            let leaf = tantivy_leaf(leaf, dictionary);
                            if is_json { json_leaf(leaf) } else { leaf }
                        }
                        Binding::Dynamic => return false,
                        computed => tantivy_leaf(computed.computed_leaf(), dictionary),
                    };
                    emit(field_path_id, PathItem::Leaf(leaf));
                }
            } else {
                match values[idx].1 {
                    Binding::Original { offset, is_json } => {
                        let (value, _) = decode_value(&doc_nodes[offset as usize..], offset);
                        match value {
                            QuickwitValue::Leaf(leaf) => {
                                let leaf = tantivy_leaf(leaf, dictionary);
                                let leaf = if is_json { json_leaf(leaf) } else { leaf };
                                emit(field_path_id, PathItem::Leaf(leaf));
                            }
                            QuickwitValue::Object(object) if object.len() > 0 => {
                                if !emit_object_paths(
                                    field_path_id,
                                    object,
                                    is_json,
                                    dictionary,
                                    stored_paths,
                                    emit,
                                ) {
                                    return false;
                                }
                            }
                            QuickwitValue::Object(_) => {
                                emit(field_path_id, PathItem::EmptyObject);
                            }
                            QuickwitValue::Array(_) => return false,
                        }
                    }
                    Binding::Dynamic => {
                        if !emit_dynamic_paths(
                            field_path_id,
                            self.bindings.dynamic(),
                            doc_nodes,
                            dictionary,
                            stored_paths,
                            emit,
                        ) {
                            return false;
                        }
                    }
                    computed => {
                        emit(
                            field_path_id,
                            PathItem::Leaf(tantivy_leaf(computed.computed_leaf(), dictionary)),
                        );
                    }
                }
            }
            idx = end;
        }
        true
    }
}

fn emit_nested_value<'a>(
    path_id: u32,
    value: QuickwitValue<'a>,
    is_json: bool,
    dictionary: &'a ByteDictionary,
    stored_paths: &StoredPathTable,
    emit: &mut impl FnMut(u32, PathItem<'a>),
) -> bool {
    match value {
        QuickwitValue::Leaf(leaf) => {
            let leaf = tantivy_leaf(leaf, dictionary);
            let leaf = if is_json { json_leaf(leaf) } else { leaf };
            emit(path_id, PathItem::Leaf(leaf));
            true
        }
        QuickwitValue::Array(array) => {
            for elem in array.iter() {
                if !matches!(elem, QuickwitValue::Leaf(_)) {
                    return false;
                }
            }
            emit(path_id, PathItem::Array(array.len()));
            for elem in array.iter() {
                let QuickwitValue::Leaf(leaf) = elem else {
                    unreachable!("validated all array elements are leaves");
                };
                let leaf = tantivy_leaf(leaf, dictionary);
                let leaf = if is_json { json_leaf(leaf) } else { leaf };
                emit(path_id, PathItem::Leaf(leaf));
            }
            true
        }
        QuickwitValue::Object(object) if object.len() > 0 => {
            emit_object_paths(path_id, object, is_json, dictionary, stored_paths, emit)
        }
        QuickwitValue::Object(_) => {
            emit(path_id, PathItem::EmptyObject);
            true
        }
    }
}

fn emit_object_paths<'a>(
    parent_path_id: u32,
    object: QuickwitObject<'a>,
    is_json: bool,
    dictionary: &'a ByteDictionary,
    stored_paths: &StoredPathTable,
    emit: &mut impl FnMut(u32, PathItem<'a>),
) -> bool {
    for (key_id, value) in object.iter_ids() {
        let Some(child_path_id) = stored_paths.lookup_child(parent_path_id, key_id) else {
            return false;
        };
        if !emit_nested_value(
            child_path_id,
            value,
            is_json,
            dictionary,
            stored_paths,
            emit,
        ) {
            return false;
        }
    }
    true
}

fn emit_dynamic_paths<'a>(
    parent_path_id: u32,
    mut entries: &[DynamicEntry],
    doc_nodes: &'a [u8],
    dictionary: &'a ByteDictionary,
    stored_paths: &StoredPathTable,
    emit: &mut impl FnMut(u32, PathItem<'a>),
) -> bool {
    while let Some((&entry, rest)) = entries.split_first() {
        match entry {
            DynamicEntry::Whole(entry_offset) => {
                let key_id = read_u32(&doc_nodes[entry_offset as usize..]);
                let Some(child_path_id) = stored_paths.lookup_child(parent_path_id, key_id) else {
                    return false;
                };
                let val_offset = entry_offset + 4;
                let (value, _) = decode_value(&doc_nodes[val_offset as usize..], val_offset);
                if !emit_nested_value(child_path_id, value, true, dictionary, stored_paths, emit) {
                    return false;
                }
                entries = rest;
            }
            DynamicEntry::PartialObject {
                key_id,
                subtree_len,
            } => {
                let Some(child_path_id) = stored_paths.lookup_child(parent_path_id, key_id) else {
                    return false;
                };
                let len = subtree_len as usize;
                if !emit_dynamic_paths(
                    child_path_id,
                    &rest[..len],
                    doc_nodes,
                    dictionary,
                    stored_paths,
                    emit,
                ) {
                    return false;
                }
                entries = &rest[len..];
            }
        }
    }
    true
}

/// Tantivy's view of a mapped field. Typed fields keep their exact mapped type; JSON fields
/// (`_source`, `_dynamic`, json) follow Tantivy's `OwnedValue::from(serde_json::Value)`.
#[derive(Clone, Copy, Debug)]
pub struct MappedValue<'a> {
    view: View<'a>,
    dictionary: &'a ByteDictionary,
}

impl<'a> MappedValue<'a> {
    #[inline]
    fn new(view: View<'a>, dictionary: &'a ByteDictionary) -> Self {
        Self { view, dictionary }
    }

    #[inline]
    fn from_value(value: QuickwitValue<'a>, is_json: bool, dictionary: &'a ByteDictionary) -> Self {
        Self::new(View::Value { value, is_json }, dictionary)
    }
}

#[derive(Clone, Copy, Debug)]
enum View<'a> {
    Original {
        nodes: &'a [u8],
        offset: u32,
        is_json: bool,
    },
    Value {
        value: QuickwitValue<'a>,
        is_json: bool,
    },
    Dynamic {
        entries: &'a [DynamicEntry],
        nodes: &'a [u8],
    },
}

impl<'a> Value<'a> for MappedValue<'a> {
    type ArrayIter = MappedArray<'a>;
    type ObjectIter = MappedObject<'a>;

    #[inline]
    fn as_value(&self) -> ReferenceValue<'a, Self> {
        let (value, is_json) = match self.view {
            View::Dynamic { entries, nodes } => {
                return ReferenceValue::Object(MappedObject(MappedObjectInner::Dynamic {
                    entries,
                    nodes,
                    dictionary: self.dictionary,
                    remaining: count_dynamic_children(entries),
                }));
            }
            View::Original {
                nodes,
                offset,
                is_json,
            } => (decode_value(&nodes[offset as usize..], offset).0, is_json),
            View::Value { value, is_json } => (value, is_json),
        };
        match value {
            QuickwitValue::Leaf(leaf) => {
                let leaf = tantivy_leaf(leaf, self.dictionary);
                ReferenceValue::Leaf(if is_json { json_leaf(leaf) } else { leaf })
            }
            QuickwitValue::Array(array) => ReferenceValue::Array(MappedArray {
                array,
                dictionary: self.dictionary,
                is_json,
            }),
            QuickwitValue::Object(object) => {
                ReferenceValue::Object(MappedObject(MappedObjectInner::Encoded {
                    object,
                    dictionary: self.dictionary,
                    is_json,
                }))
            }
        }
    }
}

#[inline]
fn count_dynamic_children(mut entries: &[DynamicEntry]) -> usize {
    let mut count = 0;
    while let Some((&entry, rest)) = entries.split_first() {
        count += 1;
        entries = match entry {
            DynamicEntry::Whole(_) => rest,
            DynamicEntry::PartialObject { subtree_len, .. } => &rest[subtree_len as usize..],
        };
    }
    count
}

#[inline]
fn tantivy_leaf<'a>(
    leaf: QuickwitLeafValue<'a>,
    dictionary: &'a ByteDictionary,
) -> ReferenceValueLeaf<'a> {
    match leaf {
        QuickwitLeafValue::Null => ReferenceValueLeaf::Null,
        QuickwitLeafValue::Bool(value) => ReferenceValueLeaf::Bool(value),
        QuickwitLeafValue::I64(value) => ReferenceValueLeaf::I64(value),
        QuickwitLeafValue::U64(value) => ReferenceValueLeaf::U64(value),
        QuickwitLeafValue::F64(value) => ReferenceValueLeaf::F64(value),
        QuickwitLeafValue::String(id) => ReferenceValueLeaf::Str(dictionary.get_str(id)),
        QuickwitLeafValue::InlineString(text) => ReferenceValueLeaf::Str(text),
        QuickwitLeafValue::Bytes(id) => ReferenceValueLeaf::Bytes(dictionary.get_bytes(id)),
        QuickwitLeafValue::DateTime(value) => ReferenceValueLeaf::Date(value),
        QuickwitLeafValue::IpAddr(id) => ReferenceValueLeaf::IpAddr(dictionary.get_ip(id)),
    }
}

#[inline]
fn is_rfc3339_candidate(bytes: &[u8]) -> bool {
    bytes.len() >= 20
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[13] == b':'
        && bytes[16] == b':'
        && bytes[0].is_ascii_digit()
}

#[inline]
fn json_leaf(leaf: ReferenceValueLeaf<'_>) -> ReferenceValueLeaf<'_> {
    match leaf {
        ReferenceValueLeaf::U64(number) => i64::try_from(number)
            .map(ReferenceValueLeaf::I64)
            .unwrap_or(leaf),
        // Match Tantivy's RFC3339 parsing and nanosecond range check.
        ReferenceValueLeaf::Str(text) if is_rfc3339_candidate(text.as_bytes()) => {
            OffsetDateTime::parse(text, &Rfc3339)
                .ok()
                .and_then(|dt| tantivy::DateTime::try_from_utc(dt.to_offset(UtcOffset::UTC)))
                .map(ReferenceValueLeaf::Date)
                .unwrap_or(leaf)
        }
        _ => leaf,
    }
}

/// Borrows the elements of a mapped array in order.
pub struct MappedArray<'a> {
    array: QuickwitArray<'a>,
    dictionary: &'a ByteDictionary,
    is_json: bool,
}

impl<'a> Iterator for MappedArray<'a> {
    type Item = MappedValue<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let (_, value) = self.array.next_entry()?;
        Some(MappedValue::from_value(
            value,
            self.is_json,
            self.dictionary,
        ))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.array.len();
        (len, Some(len))
    }
}

impl ExactSizeIterator for MappedArray<'_> {
    #[inline]
    fn len(&self) -> usize {
        self.array.len()
    }
}

/// Borrows all fields of a mapped object or the subset selected for `_dynamic`.
pub struct MappedObject<'a>(MappedObjectInner<'a>);

enum MappedObjectInner<'a> {
    Encoded {
        object: QuickwitObject<'a>,
        dictionary: &'a ByteDictionary,
        is_json: bool,
    },
    Dynamic {
        entries: &'a [DynamicEntry],
        nodes: &'a [u8],
        dictionary: &'a ByteDictionary,
        remaining: usize,
    },
}

impl<'a> Iterator for MappedObject<'a> {
    type Item = (&'a str, MappedValue<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            MappedObjectInner::Encoded {
                object,
                dictionary,
                is_json,
            } => {
                let (key_id, _, _, value) = object.next_entry()?;
                Some((
                    dictionary.get_str(key_id),
                    MappedValue::from_value(value, *is_json, dictionary),
                ))
            }
            MappedObjectInner::Dynamic {
                entries,
                nodes,
                dictionary,
                remaining,
            } => {
                let (&entry, rest) = entries.split_first()?;
                *remaining -= 1;
                match entry {
                    DynamicEntry::Whole(entry_offset) => {
                        *entries = rest;
                        let key_id = read_u32(&nodes[entry_offset as usize..]);
                        let value_offset = entry_offset + 4;
                        let (value, _) =
                            decode_value(&nodes[value_offset as usize..], value_offset);
                        Some((
                            dictionary.get_str(key_id),
                            MappedValue::from_value(value, true, dictionary),
                        ))
                    }
                    DynamicEntry::PartialObject {
                        key_id,
                        subtree_len,
                    } => {
                        let (children, rest_after_subtree) = rest.split_at(subtree_len as usize);
                        *entries = rest_after_subtree;
                        Some((
                            dictionary.get_str(key_id),
                            MappedValue::new(
                                View::Dynamic {
                                    entries: children,
                                    nodes,
                                },
                                dictionary,
                            ),
                        ))
                    }
                }
            }
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.len();
        (len, Some(len))
    }
}

impl ExactSizeIterator for MappedObject<'_> {
    #[inline]
    fn len(&self) -> usize {
        match &self.0 {
            MappedObjectInner::Encoded { object, .. } => object.len(),
            MappedObjectInner::Dynamic { remaining, .. } => *remaining,
        }
    }
}
