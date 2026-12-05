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
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FieldBindings {
    pub(super) values: Vec<(Field, Binding)>,
    pub(super) dynamic: Vec<DynamicEntry>,
    last_field_id: u32,
    is_sorted: bool,
}

impl Default for FieldBindings {
    fn default() -> Self {
        Self::with_capacity(0)
    }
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

impl ComputedLeaf {
    #[inline]
    fn as_ref_leaf(self, dictionary: &ByteDictionary) -> ReferenceValueLeaf<'_> {
        match self {
            Self::I64(v) => ReferenceValueLeaf::I64(v),
            Self::U64(v) => ReferenceValueLeaf::U64(v),
            Self::F64(v) => ReferenceValueLeaf::F64(v),
            Self::DateTime(v) => ReferenceValueLeaf::Date(v),
            Self::Bytes(id) => ReferenceValueLeaf::Bytes(dictionary.get_bytes(id)),
            Self::IpAddr(id) => ReferenceValueLeaf::IpAddr(dictionary.get_ip(id)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Binding {
    Original { offset: u32, is_json: bool },
    Dynamic,
    Computed(ComputedLeaf),
}

const _: () = assert!(std::mem::size_of::<Binding>() == 16);

/// Pre-order entry describing a `_dynamic` projection over `BatchData::nodes`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DynamicEntry {
    /// Whole `(key_id, value)` starting at `entry_offset` in `BatchData::nodes`.
    Whole(u32),
    /// `(key_id, partial_object)` whose children occupy the next `subtree_len` entries.
    PartialObject { key_id: u32, subtree_len: u32 },
}

pub(super) enum DynamicChild<'a> {
    Value(QuickwitValue<'a>),
    Partial(&'a [DynamicEntry]),
}

#[inline]
pub(super) fn next_dynamic_entry<'a>(
    entries: &mut &'a [DynamicEntry],
    nodes: &'a [u8],
) -> Option<(u32, DynamicChild<'a>)> {
    let (&entry, rest) = entries.split_first()?;
    match entry {
        DynamicEntry::Whole(entry_offset) => {
            *entries = rest;
            let key_id = read_u32(&nodes[entry_offset as usize..]);
            let value_offset = entry_offset + 4;
            let (value, _) = decode_value(&nodes[value_offset as usize..], value_offset);
            Some((key_id, DynamicChild::Value(value)))
        }
        DynamicEntry::PartialObject {
            key_id,
            subtree_len,
        } => {
            let (children, tail) = rest.split_at(subtree_len as usize);
            *entries = tail;
            Some((key_id, DynamicChild::Partial(children)))
        }
    }
}

impl FieldBindings {
    #[inline]
    pub(crate) fn with_capacity(num_fields: usize) -> Self {
        Self {
            values: Vec::with_capacity(num_fields),
            dynamic: Vec::new(),
            last_field_id: 0,
            is_sorted: true,
        }
    }

    #[inline]
    fn push_value(&mut self, field: Field, binding: Binding) {
        let field_id = field.field_id();
        if field_id < self.last_field_id {
            self.is_sorted = false;
        }
        self.last_field_id = field_id;
        self.values.push((field, binding));
    }

    #[inline]
    pub(crate) fn bind(&mut self, field: Field, offset: u32, is_json: bool) {
        self.push_value(field, Binding::Original { offset, is_json });
    }

    #[inline]
    pub(crate) fn bind_computed(&mut self, field: Field, value: ComputedLeaf) {
        self.push_value(field, Binding::Computed(value));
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
            self.push_value(field, Binding::Dynamic);
        }
    }

    #[inline]
    pub(crate) fn sort_by_field(&mut self) {
        if !self.is_sorted {
            self.values.sort_by_key(|(field, _)| *field);
            self.is_sorted = true;
        }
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
            Binding::Computed(leaf) => View::Computed(leaf),
        };
        Some((
            field,
            MappedValue {
                view,
                dictionary: self.dictionary,
            },
        ))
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
        MappedFields::new(
            self.data.nodes.get(self.doc_slice),
            &self.data.dictionary,
            &self.bindings,
        )
    }

    #[inline]
    fn resolve_stored_path(&self, path_id: u32) -> Option<&[u8]> {
        self.data.stored_paths.get(path_id)
    }

    fn for_each_stored_path<'a>(
        &'a self,
        schema: &Schema,
        emit: &mut impl FnMut(u32, PathItem<'a>),
    ) -> bool {
        let doc_nodes = self.data.nodes.get(self.doc_slice);
        let dictionary = &self.data.dictionary;
        let stored_paths = &self.data.stored_paths;

        for group in self.bindings.values.chunk_by(|a, b| a.0 == b.0) {
            let field = group[0].0;
            if !schema.get_field_entry(field).is_stored() {
                continue;
            }
            let Some(field_path_id) = stored_paths.lookup_field(field) else {
                return false;
            };

            if let [(_, binding)] = group {
                match *binding {
                    Binding::Original { offset, is_json } => {
                        let (value, _) = decode_value(&doc_nodes[offset as usize..], offset);
                        if matches!(value, QuickwitValue::Array(_))
                            || !emit_nested_value(field_path_id, value, is_json, stored_paths, emit)
                        {
                            return false;
                        }
                    }
                    Binding::Dynamic => {
                        if !emit_dynamic_paths(
                            field_path_id,
                            &self.bindings.dynamic,
                            doc_nodes,
                            stored_paths,
                            emit,
                        ) {
                            return false;
                        }
                    }
                    Binding::Computed(leaf) => {
                        emit(field_path_id, PathItem::Leaf(leaf.as_ref_leaf(dictionary)));
                    }
                }
            } else {
                for &(_, binding) in group {
                    let leaf = match binding {
                        Binding::Original { offset, is_json } => {
                            let (QuickwitValue::Leaf(leaf), _) =
                                decode_value(&doc_nodes[offset as usize..], offset)
                            else {
                                return false;
                            };
                            convert_leaf(leaf, is_json)
                        }
                        Binding::Dynamic => return false,
                        Binding::Computed(leaf) => leaf.as_ref_leaf(dictionary),
                    };
                    emit(field_path_id, PathItem::Leaf(leaf));
                }
            }
        }
        true
    }
}

fn emit_nested_value<'a>(
    path_id: u32,
    value: QuickwitValue<'a>,
    is_json: bool,
    stored_paths: &StoredPathTable,
    emit: &mut impl FnMut(u32, PathItem<'a>),
) -> bool {
    match value {
        QuickwitValue::Leaf(leaf) => {
            emit(path_id, PathItem::Leaf(convert_leaf(leaf, is_json)));
            true
        }
        QuickwitValue::Array(array) => {
            if !array
                .iter()
                .all(|elem| matches!(elem, QuickwitValue::Leaf(_)))
            {
                return false;
            }
            emit(path_id, PathItem::Array(array.len()));
            for elem in array.iter() {
                let QuickwitValue::Leaf(leaf) = elem else {
                    unreachable!("validated all array elements are leaves");
                };
                emit(path_id, PathItem::Leaf(convert_leaf(leaf, is_json)));
            }
            true
        }
        QuickwitValue::Object(object) if object.len() > 0 => {
            for (key_id, value) in object.iter_ids() {
                let Some(child_path_id) = stored_paths.lookup_child(path_id, key_id) else {
                    return false;
                };
                if !emit_nested_value(child_path_id, value, is_json, stored_paths, emit) {
                    return false;
                }
            }
            true
        }
        QuickwitValue::Object(_) => {
            emit(path_id, PathItem::EmptyObject);
            true
        }
    }
}

fn emit_dynamic_paths<'a>(
    parent_path_id: u32,
    mut entries: &'a [DynamicEntry],
    doc_nodes: &'a [u8],
    stored_paths: &StoredPathTable,
    emit: &mut impl FnMut(u32, PathItem<'a>),
) -> bool {
    while let Some((key_id, child)) = next_dynamic_entry(&mut entries, doc_nodes) {
        let Some(child_path_id) = stored_paths.lookup_child(parent_path_id, key_id) else {
            return false;
        };
        let ok = match child {
            DynamicChild::Value(value) => {
                emit_nested_value(child_path_id, value, true, stored_paths, emit)
            }
            DynamicChild::Partial(children) => {
                emit_dynamic_paths(child_path_id, children, doc_nodes, stored_paths, emit)
            }
        };
        if !ok {
            return false;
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
    fn from_value(value: QuickwitValue<'a>, is_json: bool, dictionary: &'a ByteDictionary) -> Self {
        Self {
            view: View::Value { value, is_json },
            dictionary,
        }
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
    Computed(ComputedLeaf),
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
            View::Computed(leaf) => return ReferenceValue::Leaf(leaf.as_ref_leaf(self.dictionary)),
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
            QuickwitValue::Leaf(leaf) => ReferenceValue::Leaf(convert_leaf(leaf, is_json)),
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
fn convert_leaf(leaf: QuickwitLeafValue<'_>, is_json: bool) -> ReferenceValueLeaf<'_> {
    let leaf = match leaf {
        QuickwitLeafValue::Null => ReferenceValueLeaf::Null,
        QuickwitLeafValue::Bool(value) => ReferenceValueLeaf::Bool(value),
        QuickwitLeafValue::I64(value) => ReferenceValueLeaf::I64(value),
        QuickwitLeafValue::U64(value) => ReferenceValueLeaf::U64(value),
        QuickwitLeafValue::F64(value) => ReferenceValueLeaf::F64(value),
        QuickwitLeafValue::Str(text) => ReferenceValueLeaf::Str(text),
    };
    if !is_json {
        return leaf;
    }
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

#[inline]
fn is_rfc3339_candidate(bytes: &[u8]) -> bool {
    bytes.len() >= 20
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[13] == b':'
        && bytes[16] == b':'
        && bytes[0].is_ascii_digit()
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
                let (key_id, child) = next_dynamic_entry(entries, nodes)?;
                *remaining -= 1;
                let value = match child {
                    DynamicChild::Value(value) => MappedValue::from_value(value, true, dictionary),
                    DynamicChild::Partial(children) => MappedValue {
                        view: View::Dynamic {
                            entries: children,
                            nodes,
                        },
                        dictionary,
                    },
                };
                Some((dictionary.get_str(key_id), value))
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
