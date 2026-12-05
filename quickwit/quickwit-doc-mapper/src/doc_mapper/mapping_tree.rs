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

mod quickwit_doc;

use std::any::type_name;
use std::collections::BTreeMap;
use std::net::IpAddr;
use std::str::FromStr;

use anyhow::bail;
use itertools::Itertools;
pub(crate) use quickwit_doc::MappingKeyCache;
use serde_json::Value as JsonValue;
use serde_json_borrow::{Map as BorrowedJsonMap, Value as BorrowedJsonValue};
use tantivy::schema::{
    BytesOptions, DateOptions, Field, IpAddrOptions, JsonObjectOptions, NumericOptions,
    OwnedValue as TantivyValue, SchemaBuilder, TextOptions,
};

use super::date_time_type::QuickwitDateTimeOptions;
use super::field_mapping_entry::QuickwitBoolOptions;
use super::tantivy_val_to_json::formatted_tantivy_value_to_json;
use crate::doc_mapper::field_mapping_entry::{
    QuickwitBytesOptions, QuickwitIpAddrOptions, QuickwitNumericOptions, QuickwitObjectOptions,
    QuickwitTextOptions,
};
use crate::doc_mapper::{FieldMappingType, QuickwitJsonOptions};
use crate::{Cardinality, DocParsingError, FieldMappingEntry};

#[derive(Clone, Debug)]
pub enum LeafType {
    Bool(QuickwitBoolOptions),
    Bytes(QuickwitBytesOptions),
    DateTime(QuickwitDateTimeOptions),
    F64(QuickwitNumericOptions),
    I64(QuickwitNumericOptions),
    U64(QuickwitNumericOptions),
    IpAddr(QuickwitIpAddrOptions),
    Json(QuickwitJsonOptions),
    Text(QuickwitTextOptions),
    TieBreaker,
}

impl LeafType {
    fn validate_from_json(&self, json_val: &BorrowedJsonValue) -> Result<(), String> {
        match self {
            LeafType::Text(_) => {
                if json_val.is_string() {
                    Ok(())
                } else {
                    Err(format!("expected string, got `{json_val}`"))
                }
            }
            LeafType::I64(numeric_options) => {
                i64::validate_json(json_val, numeric_options.coerce).map(|_| ())
            }
            LeafType::U64(numeric_options) => {
                u64::validate_json(json_val, numeric_options.coerce).map(|_| ())
            }
            LeafType::F64(numeric_options) => {
                f64::validate_json(json_val, numeric_options.coerce).map(|_| ())
            }
            LeafType::Bool(_) => {
                if json_val.is_bool() {
                    Ok(())
                } else {
                    Err(format!("expected boolean, got `{json_val}`"))
                }
            }
            LeafType::IpAddr(_) => {
                let Some(ip_address) = json_val.as_str() else {
                    return Err(format!("expected string, got `{json_val}`"));
                };
                IpAddr::from_str(ip_address)
                    .map_err(|err| format!("failed to parse IP address `{ip_address}`: {err}"))?;
                Ok(())
            }
            LeafType::DateTime(date_time_options) => {
                date_time_options.validate_json(json_val).map(|_| ())
            }
            LeafType::Bytes(binary_options) => {
                if let Some(byte_str) = json_val.as_str() {
                    binary_options.input_format.parse_str(byte_str)?;
                    Ok(())
                } else {
                    Err(format!(
                        "expected {} string, got `{json_val}`",
                        binary_options.input_format.as_str()
                    ))
                }
            }
            LeafType::Json(_) => {
                if json_val.is_object() {
                    Ok(())
                } else {
                    Err(format!("expected object, got `{json_val}`"))
                }
            }
            LeafType::TieBreaker => Ok(()),
        }
    }

    fn supported_for_concat(&self) -> bool {
        use LeafType::*;
        matches!(self, Text(_) | U64(_) | I64(_) | F64(_) | Bool(_) | Json(_))
        /*
            // Since concat is a JSON field, anything that JSON supports can be supported
            DateTime(_), // Could be supported if the date is converted to Rfc3339
            IpAddr(_),
            // won't be supported
            Bytes(_),
        */
    }
}

#[derive(Clone)]
pub(crate) struct MappingLeaf {
    field: Field,
    typ: LeafType,
    cardinality: Cardinality,
    // concatenate fields this field is part of
    concatenate: Vec<Field>,
}

impl MappingLeaf {
    fn validate_from_json(
        &self,
        json_value: &BorrowedJsonValue,
        strict_mode: bool,
        path: &[&str],
    ) -> Result<(), DocParsingError> {
        if matches!(self.typ, LeafType::TieBreaker) {
            return check_supplied_tie_breaker_value(
                json_value.is_null(),
                strict_mode,
                path.join("."),
            );
        }
        if json_value.is_null() {
            // We just ignore `null`.
            return Ok(());
        }
        if let BorrowedJsonValue::Array(els) = json_value {
            if self.cardinality == Cardinality::SingleValued {
                return Err(DocParsingError::MultiValuesNotSupported(path.join(".")));
            }
            for el_json_val in els {
                if el_json_val.is_null() {
                    // We just ignore `null`.
                    continue;
                }
                self.typ
                    .validate_from_json(el_json_val)
                    .map_err(|err_msg| DocParsingError::ValueError(path.join("."), err_msg))?;
            }
            return Ok(());
        }

        self.typ
            .validate_from_json(json_value)
            .map_err(|err_msg| DocParsingError::ValueError(path.join("."), err_msg))?;

        Ok(())
    }

    fn populate_json<'a>(
        &'a self,
        named_doc: &mut BTreeMap<String, Vec<TantivyValue>>,
        field_path: &[&'a str],
        doc_json: &mut serde_json::Map<String, JsonValue>,
    ) {
        if let Some(json_val) =
            extract_json_val(self.get_type(), named_doc, field_path, self.cardinality)
        {
            insert_json_val(field_path, json_val, doc_json);
        }
    }

    pub fn get_type(&self) -> &LeafType {
        &self.typ
    }
}

fn extract_json_val(
    leaf_type: &LeafType,
    named_doc: &mut BTreeMap<String, Vec<TantivyValue>>,
    field_path: &[&str],
    cardinality: Cardinality,
) -> Option<JsonValue> {
    let mut full_path = field_path.join(".");
    let vals: Vec<TantivyValue> = if let Some(vals) = named_doc.remove(&full_path) {
        // we have our value directly
        vals
    } else {
        let mut end_range = full_path.clone();
        full_path.push('.');
        // '/' is the character directly after . lexicographically
        end_range.push('/');

        // TODO use BTreeMap::drain once it exists and is stable
        let matches = named_doc
            .range::<String, _>(&full_path..&end_range)
            .map(|(k, _)| k.clone())
            .collect::<Vec<_>>();

        if !matches.is_empty() {
            let mut map = Vec::new();
            for match_ in matches {
                let Some(suffix) = match_.strip_prefix(&full_path) else {
                    // this should never happen
                    continue;
                };
                let Some(tantivy_values) = named_doc.remove(&match_) else {
                    continue;
                };

                add_key_to_vec_map(&mut map, suffix, tantivy_values);
            }
            vec![TantivyValue::Object(map)]
        } else {
            // we didn't find our value, or any child of it, but maybe what we search is actually a
            // json field closer to the root?
            let mut split_point_iter = (1..(field_path.len())).rev();
            loop {
                let split_point = split_point_iter.next()?;
                let (doc_path, json_path) = field_path.split_at(split_point);
                let prefix_path = doc_path.join(".");
                if let Some(vals) = named_doc.get_mut(&prefix_path) {
                    // if we found a possible json field, there is no point in searching higher, our
                    // result would have been in it.
                    break extract_val_from_tantivy_val(json_path, vals);
                }
            }
        }
    };
    let mut vals_with_correct_type_it = vals
        .into_iter()
        .flat_map(|value| formatted_tantivy_value_to_json(value, leaf_type));
    match cardinality {
        Cardinality::SingleValued => vals_with_correct_type_it.next(),
        Cardinality::MultiValued => Some(JsonValue::Array(vals_with_correct_type_it.collect())),
    }
}

/// extract a subfield from a TantivyValue. The path must be non-empty
fn extract_val_from_tantivy_val(
    full_path: &[&str],
    tantivy_values: &mut [TantivyValue],
) -> Vec<TantivyValue> {
    // return *objects* matching path
    fn extract_val_aux<'a>(
        path: &[&str],
        tantivy_values: &'a mut [TantivyValue],
    ) -> Vec<&'a mut Vec<(String, TantivyValue)>> {
        let mut maps: Vec<&'a mut Vec<(String, TantivyValue)>> = tantivy_values
            .iter_mut()
            .filter_map(|value| {
                if let TantivyValue::Object(map) = value {
                    Some(map)
                } else {
                    None
                }
            })
            .collect();
        let mut scratch_buffer = Vec::new();
        for path_segment in path {
            scratch_buffer.extend(
                maps.drain(..)
                    .flatten()
                    .filter(|(key, _)| key == path_segment)
                    .filter_map(|(_, value)| {
                        if let TantivyValue::Object(map) = value {
                            Some(map)
                        } else {
                            None
                        }
                    }),
            );
            std::mem::swap(&mut maps, &mut scratch_buffer);
        }
        maps
    }

    let Some((last_segment, path)) = full_path.split_last() else {
        return Vec::new();
    };

    let mut results = Vec::new();
    for object in extract_val_aux(path, tantivy_values) {
        // TODO use extract_if once it's stable
        let mut i = 0;
        while i < object.len() {
            if object[i].0 == *last_segment {
                let (_, val) = object.swap_remove(i);
                match val {
                    TantivyValue::Array(mut vals) => results.append(&mut vals),
                    _ => results.push(val),
                }
            } else {
                i += 1;
            }
        }
    }

    results
}

fn add_key_to_vec_map(
    mut map: &mut Vec<(String, TantivyValue)>,
    suffix: &str,
    mut tantivy_value: Vec<TantivyValue>,
) {
    let Ok(full_inner_path) = crate::routing_expression::parse_field_name(suffix) else {
        return;
    };
    let Some((last_segment, inner_path)) = full_inner_path.split_last() else {
        return;
    };
    for path_segment in inner_path {
        // there is a cleaner way with find(), but the borrow checker is unhappy for no real reason
        // thinking there are lifetime issues between two exclusive branches
        map = if let Some(pos) = map.iter().position(|(key, _)| key == path_segment) {
            if let (_, TantivyValue::Object(ref mut value)) = map[pos] {
                value
            } else {
                // there is already a key before the end of the path ?!
                return;
            }
        } else {
            map.push((path_segment.to_string(), TantivyValue::Object(Vec::new())));
            let TantivyValue::Object(ref mut new_map) = map.last_mut().unwrap().1 else {
                unreachable!();
            };
            new_map
        }
    }
    // if we are here the doc mapping was changed from obj to json. We don't really know if the
    // field of that obj was multivalued or not. As a best effort, we say it was multivalued
    // if we have !=1 value. We could always return a vec, but then *every* field would be
    // transformed into an array of itself.
    if tantivy_value.len() == 1 {
        map.push((last_segment.to_string(), tantivy_value.pop().unwrap()));
    } else {
        map.push((last_segment.to_string(), TantivyValue::Array(tantivy_value)));
    }
}

fn insert_json_val(
    field_path: &[&str], //< may not be empty
    json_val: JsonValue,
    mut doc_json: &mut serde_json::Map<String, JsonValue>,
) {
    let (last_field_name, up_to_last) = field_path.split_last().expect("Empty path is forbidden");
    for &field_name in up_to_last {
        let entry = doc_json
            .entry(field_name.to_string())
            .or_insert_with(|| JsonValue::Object(Default::default()));
        if let JsonValue::Object(child_json_obj) = entry {
            doc_json = child_json_obj;
        } else {
            return;
        }
    }
    doc_json.insert(last_field_name.to_string(), json_val);
}

/// Tie-breaker values are generated by Quickwit, so a supplied value is rejected in strict mode
/// and ignored otherwise. `null` counts as no value.
fn check_supplied_tie_breaker_value(
    is_null: bool,
    strict_mode: bool,
    path: String,
) -> Result<(), DocParsingError> {
    if strict_mode && !is_null {
        return Err(DocParsingError::ValueError(
            path,
            "tie_breaker values are generated by Quickwit and cannot be provided in strict mode"
                .to_string(),
        ));
    }
    Ok(())
}

pub(crate) trait NumVal: Sized + FromStr {
    fn from_json_number(num: &serde_json::Number) -> Option<Self>;

    fn from_numeric_string(text: &str, coerce: bool) -> Result<Self, String> {
        if !coerce {
            return Err(format!(
                "expected JSON number, got string `\"{text}\"`. enable coercion to {} with the \
                 `coerce` parameter in the field mapping",
                type_name::<Self>()
            ));
        }
        text.parse().map_err(|_| {
            format!(
                "failed to coerce JSON string `\"{text}\"` to {}",
                type_name::<Self>()
            )
        })
    }

    fn validate_json(json_val: &BorrowedJsonValue, coerce: bool) -> Result<(), String> {
        match json_val {
            BorrowedJsonValue::Number(num_val) => {
                let num_val = serde_json::Number::from(*num_val);
                Self::from_json_number(&num_val).ok_or_else(|| {
                    format!(
                        "expected {}, got inconvertible JSON number `{}`",
                        type_name::<Self>(),
                        num_val
                    )
                })?;
                Ok(())
            }
            BorrowedJsonValue::Str(text) => Self::from_numeric_string(text, coerce).map(|_| ()),
            _ => {
                let message = if coerce {
                    format!("expected JSON number or string, got `{json_val}`")
                } else {
                    format!("expected JSON number, got `{json_val}`")
                };
                Err(message)
            }
        }
    }
}

impl NumVal for u64 {
    fn from_json_number(num: &serde_json::Number) -> Option<Self> {
        num.as_u64()
    }
}

impl NumVal for i64 {
    fn from_json_number(num: &serde_json::Number) -> Option<Self> {
        num.as_i64()
    }
}
impl NumVal for f64 {
    fn from_json_number(num: &serde_json::Number) -> Option<Self> {
        num.as_f64()
    }
}

#[derive(Clone, Default)]
pub(crate) struct MappingNode {
    /// Dense tree node index assigned once when building the mapping tree (root = 0).
    pub(super) node_id: u32,
    pub(super) branches_vec: Vec<(String, MappingTree)>,
    branch_indices: rustc_hash::FxHashMap<String, u32>,
}

impl MappingNode {
    #[inline]
    pub(super) fn branch_index(&self, field_name: &str) -> Option<u32> {
        self.branch_indices.get(field_name).copied()
    }

    #[inline]
    pub(super) fn branch_at(&self, index: u32) -> &MappingTree {
        &self.branches_vec[index as usize].1
    }

    #[inline]
    fn get_branch(&self, field_name: &str) -> Option<&MappingTree> {
        let index = *self.branch_indices.get(field_name)?;
        Some(&self.branches_vec[index as usize].1)
    }

    #[inline]
    fn get_branch_mut(&mut self, field_name: &str) -> Option<&mut MappingTree> {
        let index = *self.branch_indices.get(field_name)?;
        Some(&mut self.branches_vec[index as usize].1)
    }

    fn contains_branch(&self, field_name: &str) -> bool {
        self.branch_indices.contains_key(field_name)
    }

    fn assign_node_ids(&mut self, next_id: &mut u32) {
        self.node_id = *next_id;
        *next_id += 1;
        for (_, child_tree) in &mut self.branches_vec {
            if let MappingTree::Node(child_node) = child_tree {
                child_node.assign_node_ids(next_id);
            }
        }
    }

    /// Finds the field mapping type for a given field path in the mapping tree.
    /// Dots in `field_path_as_str` define the boundaries between field names.
    /// If a dot is part of a field name, it must be escaped with '\'.
    pub fn find_field_mapping_type(&self, field_path_as_str: &str) -> Option<FieldMappingType> {
        let field_path = build_field_path_from_str(field_path_as_str);
        self.internal_find_field_mapping_type(&field_path)
    }

    fn internal_find_field_mapping_type(&self, field_path: &[String]) -> Option<FieldMappingType> {
        let (first_path_fragment, sub_field_path) = field_path.split_first()?;
        let child_tree = self.get_branch(first_path_fragment)?;
        match (child_tree, sub_field_path.is_empty()) {
            (_, true) => Some(child_tree.clone().into()),
            (MappingTree::Leaf(_), false) => None,
            (MappingTree::Node(child_node), false) => {
                child_node.internal_find_field_mapping_type(sub_field_path)
            }
        }
    }

    /// Finds the field mapping type for a given field path in the mapping tree.
    /// Dots in `field_path_as_str` define the boundaries between field names.
    /// If a dot is part of a field name, it must be escaped with '\'.
    pub fn find_field_mapping_leaf<'a>(
        &'a mut self,
        field_path_as_str: &str,
    ) -> Option<impl Iterator<Item = &'a mut MappingLeaf> + use<'a>> {
        let field_path = build_field_path_from_str(field_path_as_str);
        self.internal_find_field_mapping_leaf(&field_path)
    }

    fn internal_find_field_mapping_leaf<'a>(
        &'a mut self,
        field_path: &[String],
    ) -> Option<impl Iterator<Item = &'a mut MappingLeaf> + use<'a>> {
        let (first_path_fragment, sub_field_path) = field_path.split_first()?;
        let child_tree = self.get_branch_mut(first_path_fragment)?;
        match (child_tree, sub_field_path.is_empty()) {
            (MappingTree::Leaf(_), false) => None,
            (MappingTree::Node(child_node), false) => {
                child_node.internal_find_field_mapping_leaf(sub_field_path)
            }
            (MappingTree::Leaf(leaf), true) => Some([leaf].into_iter()),
            (MappingTree::Node(_), true) => None,
        }
    }

    #[cfg(test)]
    pub fn num_fields(&self) -> usize {
        self.branches_vec.len()
    }

    pub fn insert(&mut self, path: &str, node: MappingTree) {
        if let Some(&existing_index) = self.branch_indices.get(path) {
            self.branches_vec[existing_index as usize].1 = node;
        } else {
            let index = self.branches_vec.len() as u32;
            self.branches_vec.push((path.to_string(), node));
            self.branch_indices.insert(path.to_string(), index);
        }
    }

    pub fn ordered_field_mapping_entries(&self) -> Vec<FieldMappingEntry> {
        self.branches_vec
            .iter()
            .map(|(field_name, child_tree)| FieldMappingEntry {
                name: field_name.clone(),
                mapping_type: child_tree.clone().into(),
            })
            .collect()
    }

    pub fn validate_from_json<'a>(
        &self,
        json_obj: &'a BorrowedJsonMap,
        strict_mode: bool,
        path: &mut Vec<&'a str>,
    ) -> Result<(), DocParsingError> {
        for (field_name, json_val) in json_obj.iter() {
            if let Some(child_tree) = self.get_branch(field_name) {
                path.push(field_name);
                child_tree.validate_from_json(json_val, path, strict_mode)?;
                path.pop();
            } else if strict_mode {
                path.push(field_name);
                let field_path = path.join(".");
                return Err(DocParsingError::NoSuchFieldInSchema(field_path));
            }
        }
        Ok(())
    }

    pub fn populate_json<'a>(
        &'a self,
        named_doc: &mut BTreeMap<String, Vec<TantivyValue>>,
        field_path: &mut Vec<&'a str>,
        doc_json: &mut serde_json::Map<String, JsonValue>,
    ) {
        for (field_name, field_mapping) in &self.branches_vec {
            field_path.push(field_name);
            field_mapping.populate_json(named_doc, field_path, doc_json);
            field_path.pop();
        }
    }
}

impl From<MappingTree> for FieldMappingType {
    fn from(mapping_tree: MappingTree) -> Self {
        match mapping_tree {
            MappingTree::Leaf(leaf) => leaf.into(),
            MappingTree::Node(node) => FieldMappingType::Object(QuickwitObjectOptions {
                field_mappings: node.into(),
            }),
        }
    }
}

impl From<MappingLeaf> for FieldMappingType {
    fn from(leaf: MappingLeaf) -> Self {
        match leaf.typ {
            LeafType::Text(opt) => FieldMappingType::Text(opt, leaf.cardinality),
            LeafType::I64(opt) => FieldMappingType::I64(opt, leaf.cardinality),
            LeafType::U64(opt) => FieldMappingType::U64(opt, leaf.cardinality),
            LeafType::F64(opt) => FieldMappingType::F64(opt, leaf.cardinality),
            LeafType::Bool(opt) => FieldMappingType::Bool(opt, leaf.cardinality),
            LeafType::IpAddr(opt) => FieldMappingType::IpAddr(opt, leaf.cardinality),
            LeafType::DateTime(opt) => FieldMappingType::DateTime(opt, leaf.cardinality),
            LeafType::Bytes(opt) => FieldMappingType::Bytes(opt, leaf.cardinality),
            LeafType::Json(opt) => FieldMappingType::Json(opt, leaf.cardinality),
            LeafType::TieBreaker => FieldMappingType::TieBreaker,
        }
    }
}

impl From<MappingNode> for Vec<FieldMappingEntry> {
    fn from(node: MappingNode) -> Self {
        node.ordered_field_mapping_entries()
    }
}

/// Returns true if the JSON value carries no data for an `object` field, in which case the field
/// and all of its subfields are ignored.
///
/// This is the case for `null`, an empty array, and an array containing only `null` elements.
/// Arrays are only inspected one level deep: nested arrays (e.g. `[[]]`) are not considered empty.
fn is_empty_borrowed_json_value(json_value: &BorrowedJsonValue) -> bool {
    if json_value.is_null() {
        return true;
    }
    if let BorrowedJsonValue::Array(elements) = json_value {
        return elements.iter().all(BorrowedJsonValue::is_null);
    }
    false
}

#[derive(Clone)]
pub(crate) enum MappingTree {
    Leaf(MappingLeaf),
    Node(MappingNode),
}

impl MappingTree {
    fn validate_from_json<'a>(
        &self,
        json_value: &'a BorrowedJsonValue<'a>,
        field_path: &mut Vec<&'a str>,
        strict_mode: bool,
    ) -> Result<(), DocParsingError> {
        match self {
            MappingTree::Leaf(mapping_leaf) => {
                mapping_leaf.validate_from_json(json_value, strict_mode, field_path)
            }
            MappingTree::Node(mapping_node) => {
                if is_empty_borrowed_json_value(json_value) {
                    return Ok(());
                }
                if let Some(json_obj) = json_value.as_object() {
                    mapping_node.validate_from_json(json_obj, strict_mode, field_path)
                } else {
                    Err(DocParsingError::ValueError(
                        field_path.join("."),
                        format!("expected an JSON object, got {json_value}"),
                    ))
                }
            }
        }
    }

    fn populate_json<'a>(
        &'a self,
        named_doc: &mut BTreeMap<String, Vec<TantivyValue>>,
        field_path: &mut Vec<&'a str>,
        doc_json: &mut serde_json::Map<String, JsonValue>,
    ) {
        match self {
            MappingTree::Leaf(mapping_leaf) => {
                mapping_leaf.populate_json(named_doc, field_path, doc_json)
            }
            MappingTree::Node(mapping_node) => {
                mapping_node.populate_json(named_doc, field_path, doc_json);
            }
        }
    }
}

pub(crate) struct MappingNodeRoot {
    /// The root of a mapping tree
    pub field_mappings: MappingNode,
    /// Total number of `MappingNode`s in the tree (used to size `MappingKeyCache`).
    pub num_mapping_nodes: usize,
    /// The list of concatenate fields which includes the dynamic field
    pub concatenate_dynamic_fields: Vec<Field>,
}

pub(crate) fn build_mapping_tree(
    entries: &[FieldMappingEntry],
    schema: &mut SchemaBuilder,
) -> anyhow::Result<MappingNodeRoot> {
    let mut field_path = Vec::new();
    let mut root = build_mapping_tree_from_entries(entries, &mut field_path, schema)?;
    let mut next_node_id = 0u32;
    root.field_mappings.assign_node_ids(&mut next_node_id);
    root.num_mapping_nodes = next_node_id as usize;
    Ok(root)
}

fn build_mapping_tree_from_entries<'a>(
    entries: &'a [FieldMappingEntry],
    field_path: &mut Vec<&'a str>,
    schema: &mut SchemaBuilder,
) -> anyhow::Result<MappingNodeRoot> {
    let mut mapping_node = MappingNode::default();
    let mut concatenate_fields = Vec::new();
    let mut concatenate_dynamic_fields = Vec::new();
    for entry in entries {
        if let FieldMappingType::Concatenate(_) = &entry.mapping_type {
            concatenate_fields.push(entry);
        } else {
            field_path.push(&entry.name);
            if mapping_node.contains_branch(&entry.name) {
                bail!("duplicated field definition `{}`", entry.name);
            }
            let (child_tree, mut dynamic_fields) =
                build_mapping_from_field_type(&entry.mapping_type, field_path, schema)?;
            field_path.pop();
            mapping_node.insert(&entry.name, child_tree);
            concatenate_dynamic_fields.append(&mut dynamic_fields);
        }
    }
    for concatenate_field_entry in concatenate_fields {
        let FieldMappingType::Concatenate(options) = &concatenate_field_entry.mapping_type else {
            // we only pushed Concatenate fields in `concatenate_fields`
            unreachable!();
        };
        let name = &concatenate_field_entry.name;
        if mapping_node.contains_branch(name) {
            bail!("duplicated field definition `{}`", name);
        }
        let text_options: JsonObjectOptions = options.clone().into();
        let field = schema.add_json_field(name, text_options);
        for sub_field in &options.concatenate_fields {
            for matched_field in
                mapping_node
                    .find_field_mapping_leaf(sub_field)
                    .ok_or_else(|| {
                        anyhow::anyhow!("concatenate field uses an unknown field `{sub_field}`")
                    })?
            {
                if !matched_field.typ.supported_for_concat() {
                    bail!(
                        "subfield `{}` not supported inside a concatenate field",
                        sub_field
                    );
                }
                matched_field.concatenate.push(field);
            }
        }
        if options.include_dynamic_fields {
            concatenate_dynamic_fields.push(field);
        }
    }
    Ok(MappingNodeRoot {
        field_mappings: mapping_node,
        num_mapping_nodes: 0,
        concatenate_dynamic_fields,
    })
}

fn get_numeric_options_for_bool_field(
    quickwit_bool_options: &QuickwitBoolOptions,
) -> NumericOptions {
    let mut numeric_options = NumericOptions::default();
    if quickwit_bool_options.stored {
        numeric_options = numeric_options.set_stored();
    }
    if quickwit_bool_options.indexed {
        numeric_options = numeric_options.set_indexed();
    }
    if quickwit_bool_options.fast {
        numeric_options = numeric_options.set_fast();
    }
    numeric_options
}

fn get_numeric_options_for_numeric_field(
    quickwit_numeric_options: &QuickwitNumericOptions,
) -> NumericOptions {
    let mut numeric_options = NumericOptions::default();
    if quickwit_numeric_options.stored {
        numeric_options = numeric_options.set_stored();
    }
    if quickwit_numeric_options.indexed {
        numeric_options = numeric_options.set_indexed();
    }
    if quickwit_numeric_options.fast {
        numeric_options = numeric_options.set_fast();
    }
    numeric_options
}

fn get_date_time_options(quickwit_date_time_options: &QuickwitDateTimeOptions) -> DateOptions {
    let mut date_time_options = DateOptions::default();
    if quickwit_date_time_options.stored {
        date_time_options = date_time_options.set_stored();
    }
    if quickwit_date_time_options.indexed {
        date_time_options = date_time_options.set_indexed();
    }
    if quickwit_date_time_options.fast {
        date_time_options = date_time_options.set_fast();
    }
    date_time_options.set_precision(quickwit_date_time_options.fast_precision)
}

fn get_bytes_options(quickwit_numeric_options: &QuickwitBytesOptions) -> BytesOptions {
    let mut bytes_options = BytesOptions::default();
    if quickwit_numeric_options.indexed {
        bytes_options = bytes_options.set_indexed();
    }
    if quickwit_numeric_options.fast {
        bytes_options = bytes_options.set_fast();
    }
    if quickwit_numeric_options.stored {
        bytes_options = bytes_options.set_stored();
    }
    bytes_options
}

fn get_ip_address_options(quickwit_ip_address_options: &QuickwitIpAddrOptions) -> IpAddrOptions {
    let mut ip_address_options = IpAddrOptions::default();
    if quickwit_ip_address_options.stored {
        ip_address_options = ip_address_options.set_stored();
    }
    if quickwit_ip_address_options.indexed {
        ip_address_options = ip_address_options.set_indexed();
    }
    if quickwit_ip_address_options.fast {
        ip_address_options = ip_address_options.set_fast();
    }
    ip_address_options
}

/// Creates a tantivy field name for a given field path.
///
/// By field path, we mean the list of `field_name` that are crossed
/// to reach the field starting from the root of the document.
/// There can be more than one due to quickwit object type.
///
/// We simply concatenate these field names, interleaving them with '.'.
/// If a fieldname itself contains a '.', we escape it with '\'.
/// ('\' itself is forbidden).
fn field_name_for_field_path(field_path: &[&str]) -> String {
    field_path.iter().cloned().map(escape_dots).join(".")
}

/// Builds the sequence of field names crossed to reach the field
/// starting from the root of the document.
/// Dots '.' define the boundaries between field names.
/// If a dot is part of a field name, it must be escaped with '\'.
pub(crate) fn build_field_path_from_str(field_path_as_str: &str) -> Vec<String> {
    let mut field_path = Vec::new();
    let mut current_path_fragment = String::new();
    let mut escaped = false;
    for char in field_path_as_str.chars() {
        if escaped {
            current_path_fragment.push(char);
            escaped = false;
        } else if char == '\\' {
            escaped = true;
        } else if char == '.' {
            let path_fragment = std::mem::take(&mut current_path_fragment);
            field_path.push(path_fragment);
        } else {
            current_path_fragment.push(char);
        }
    }
    if !current_path_fragment.is_empty() {
        field_path.push(current_path_fragment);
    }
    field_path
}

fn escape_dots(field_name: &str) -> String {
    let mut escaped_field_name = String::new();
    for chr in field_name.chars() {
        if chr == '.' {
            escaped_field_name.push('\\');
        }
        escaped_field_name.push(chr);
    }
    escaped_field_name
}

/// build a sub-mapping tree from the fields it contains.
///
/// also returns the list of concatenate fields which consume the dynamic field
fn build_mapping_from_field_type<'a>(
    field_mapping_type: &'a FieldMappingType,
    field_path: &mut Vec<&'a str>,
    schema_builder: &mut SchemaBuilder,
) -> anyhow::Result<(MappingTree, Vec<Field>)> {
    let field_name = field_name_for_field_path(field_path);
    match field_mapping_type {
        FieldMappingType::Text(options, cardinality) => {
            let text_options: TextOptions = options.clone().into();
            let field = schema_builder.add_text_field(&field_name, text_options);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::Text(options.clone()),
                cardinality: *cardinality,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::I64(options, cardinality) => {
            let numeric_options = get_numeric_options_for_numeric_field(options);
            let field = schema_builder.add_i64_field(&field_name, numeric_options);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::I64(options.clone()),
                cardinality: *cardinality,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::U64(options, cardinality) => {
            let numeric_options = get_numeric_options_for_numeric_field(options);
            let field = schema_builder.add_u64_field(&field_name, numeric_options);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::U64(options.clone()),
                cardinality: *cardinality,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::TieBreaker => {
            let field = schema_builder.add_tie_breaker_field(&field_name);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::TieBreaker,
                cardinality: Cardinality::SingleValued,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::F64(options, cardinality) => {
            let numeric_options = get_numeric_options_for_numeric_field(options);
            let field = schema_builder.add_f64_field(&field_name, numeric_options);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::F64(options.clone()),
                cardinality: *cardinality,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::Bool(options, cardinality) => {
            let numeric_options = get_numeric_options_for_bool_field(options);
            let field = schema_builder.add_bool_field(&field_name, numeric_options);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::Bool(options.clone()),
                cardinality: *cardinality,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::IpAddr(options, cardinality) => {
            let ip_addr_options = get_ip_address_options(options);
            let field = schema_builder.add_ip_addr_field(&field_name, ip_addr_options);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::IpAddr(options.clone()),
                cardinality: *cardinality,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::DateTime(options, cardinality) => {
            let date_time_options = get_date_time_options(options);
            let field = schema_builder.add_date_field(&field_name, date_time_options);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::DateTime(options.clone()),
                cardinality: *cardinality,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::Bytes(options, cardinality) => {
            let bytes_options = get_bytes_options(options);
            let field = schema_builder.add_bytes_field(&field_name, bytes_options);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::Bytes(options.clone()),
                cardinality: *cardinality,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::Json(options, cardinality) => {
            let json_options = JsonObjectOptions::from(options.clone());
            let field = schema_builder.add_json_field(&field_name, json_options);
            let mapping_leaf = MappingLeaf {
                field,
                typ: LeafType::Json(options.clone()),
                cardinality: *cardinality,
                concatenate: Vec::new(),
            };
            Ok((MappingTree::Leaf(mapping_leaf), Vec::new()))
        }
        FieldMappingType::Object(entries) => {
            let MappingNodeRoot {
                field_mappings,
                concatenate_dynamic_fields,
                ..
            } = build_mapping_tree_from_entries(
                &entries.field_mappings,
                field_path,
                schema_builder,
            )?;
            Ok((
                MappingTree::Node(field_mappings),
                concatenate_dynamic_fields,
            ))
        }
        FieldMappingType::Concatenate(_) => {
            bail!("Concatenate shouldn't reach build_mapping_from_field_type: this is a bug")
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use serde_json::{Value as JsonValue, json};
    use tantivy::DateTime;
    use tantivy::schema::{Field, IntoIpv6Addr, OwnedValue as TantivyValue, Value};
    use time::OffsetDateTime;
    use time::macros::datetime;

    use super::{LeafType, MappingLeaf, add_key_to_vec_map, extract_val_from_tantivy_val};
    use crate::{Cardinality, DocMapper, DocParsingError};

    fn map_single_field(
        field_mapping: JsonValue,
        value: JsonValue,
    ) -> Result<Vec<TantivyValue>, DocParsingError> {
        let mut field = field_mapping;
        field
            .as_object_mut()
            .unwrap()
            .insert("name".into(), json!("f"));
        let mapper: DocMapper = serde_json::from_value(json!({
            "mode": "strict",
            "field_mappings": [field]
        }))
        .unwrap();
        let (_, doc) = mapper.doc_from_json_str(&json!({"f": value}).to_string())?;
        let schema = mapper.schema();
        let field_id = schema.get_field("f").unwrap();
        Ok(doc.get_all(field_id).map(TantivyValue::from).collect())
    }

    fn parse_leaf(field_mapping: JsonValue, value: JsonValue) -> Result<TantivyValue, String> {
        match map_single_field(field_mapping, value) {
            Ok(mut values) => Ok(values.pop().unwrap()),
            Err(DocParsingError::ValueError(_, msg)) => Err(msg),
            Err(other) => Err(other.to_string()),
        }
    }

    #[test]
    fn test_field_name_from_field_path() {
        assert_eq!(super::field_name_for_field_path(&[]), "");
        assert_eq!(super::field_name_for_field_path(&["hello"]), "hello");
        assert_eq!(
            super::field_name_for_field_path(&["one", "two", "three"]),
            "one.two.three"
        );
        assert_eq!(super::field_name_for_field_path(&["one.two"]), r"one\.two");
        assert_eq!(
            super::field_name_for_field_path(&["one.two", "three"]),
            r"one\.two.three"
        );
    }

    #[test]
    fn test_parse_numeric_and_bool_mappings() {
        assert_eq!(
            parse_leaf(json!({"type": "u64"}), json!(20i64)).unwrap(),
            TantivyValue::U64(20)
        );
        assert_eq!(
            parse_leaf(json!({"type": "u64"}), json!("20")).unwrap(),
            TantivyValue::U64(20)
        );
        assert_eq!(
            parse_leaf(json!({"type": "u64"}), json!("foo")).unwrap_err(),
            "failed to coerce JSON string `\"foo\"` to u64"
        );
        assert_eq!(
            parse_leaf(json!({"type": "u64", "coerce": false}), json!("20")).unwrap_err(),
            "expected JSON number, got string `\"20\"`. enable coercion to u64 with the `coerce` \
             parameter in the field mapping"
        );
        assert_eq!(
            parse_leaf(json!({"type": "u64"}), json!(-20i64)).unwrap_err(),
            "expected u64, got inconvertible JSON number `-20`"
        );
        assert_eq!(
            parse_leaf(json!({"type": "i64"}), json!(20u64)).unwrap(),
            TantivyValue::I64(20)
        );
        assert_eq!(
            parse_leaf(json!({"type": "i64"}), json!(20.2f64)).unwrap_err(),
            "expected i64, got inconvertible JSON number `20.2`"
        );
        assert_eq!(
            parse_leaf(json!({"type": "i64"}), json!(u64::MAX)).unwrap_err(),
            "expected i64, got inconvertible JSON number `18446744073709551615`"
        );
        assert_eq!(
            parse_leaf(json!({"type": "f64"}), json!(4_000u64)).unwrap(),
            TantivyValue::F64(4_000f64)
        );
        assert_eq!(
            parse_leaf(json!({"type": "bool"}), json!(true)).unwrap(),
            TantivyValue::Bool(true)
        );
        assert_eq!(
            map_single_field(json!({"type": "array<bool>"}), json!([true, false, true])).unwrap(),
            vec![true.into(), false.into(), true.into()]
        );
        assert_eq!(
            map_single_field(json!({"type": "array<i64>"}), json!([10u64, 20u64])).unwrap(),
            vec![10i64.into(), 20i64.into()]
        );
        assert!(
            map_single_field(json!({"type": "array<i64>"}), json!(null))
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            map_single_field(json!({"type": "array<i64>"}), json!(10u64)).unwrap(),
            vec![10i64.into()]
        );
        assert_eq!(
            map_single_field(json!({"type": "array<i64>"}), json!([10u64, [1u64, 2u64]]))
                .unwrap_err()
                .to_string(),
            "the field `f` could not be parsed: expected JSON number or string, got `[1,2]`"
        );
    }

    #[test]
    fn test_parse_ip_text_datetime_and_bytes_mappings() {
        for ip_str in [
            "127.0.0.0",
            "2605:2700:0:3::4713:93e3",
            "::afff:4567:890a",
            "10.10.12.123",
            "192.168.0.1",
            "2001:db8::1:0:0:1",
        ] {
            let parsed = parse_leaf(json!({"type": "ip"}), json!(ip_str)).unwrap();
            assert_eq!(
                parsed,
                TantivyValue::IpAddr(ip_str.parse::<IpAddr>().unwrap().into_ipv6_addr())
            );
        }
        assert!(
            parse_leaf(json!({"type": "ip"}), json!("foo"))
                .unwrap_err()
                .contains("failed to parse IP address `foo`")
        );
        assert_eq!(
            parse_leaf(json!({"type": "ip"}), json!(1200)).unwrap_err(),
            "expected string, got `1200`"
        );

        assert_eq!(
            parse_leaf(json!({"type": "text"}), json!("bacon and eggs")).unwrap(),
            TantivyValue::Str("bacon and eggs".to_string())
        );
        assert_eq!(
            parse_leaf(json!({"type": "text"}), json!(2u64)).unwrap_err(),
            "expected string, got `2`"
        );

        let dt = datetime!(2021-12-19 17:39:57 UTC);
        assert_eq!(
            parse_leaf(
                json!({"type": "datetime"}),
                json!("2021-12-19T16:39:57-01:00")
            )
            .unwrap(),
            TantivyValue::Date(DateTime::from_utc(dt))
        );
        let unix_ts_secs = OffsetDateTime::now_utc().unix_timestamp();
        let float_dt = match parse_leaf(
            json!({"type": "datetime"}),
            json!(unix_ts_secs as f64 + 0.1),
        )
        .unwrap()
        {
            TantivyValue::Date(d) => d,
            other => panic!("expected datetime, got {other:?}"),
        };
        assert!((float_dt.into_timestamp_millis() - (unix_ts_secs * 1_000 + 100)).abs() <= 1);
        assert_eq!(
            parse_leaf(json!({"type": "datetime"}), json!(unix_ts_secs)).unwrap(),
            TantivyValue::Date(DateTime::from_timestamp_secs(unix_ts_secs))
        );
        assert_eq!(
            parse_leaf(json!({"type": "datetime"}), json!("foo-datetime")).unwrap_err(),
            "failed to parse datetime `foo-datetime` using the following formats: `rfc3339`, \
             `unix_timestamp`"
        );
        assert_eq!(
            parse_leaf(json!({"type": "array<datetime>"}), json!([["foo", "bar"]])).unwrap_err(),
            "failed to parse datetime: expected a float, integer, or string, got \
             `[\"foo\",\"bar\"]`"
        );

        let b64 = parse_leaf(
            json!({"type": "bytes"}),
            json!("dGhpcyBpcyBhIGJhc2U2NCBlbmNvZGVkIHN0cmluZw=="),
        )
        .unwrap();
        assert_eq!(
            (&b64).as_bytes().unwrap(),
            b"this is a base64 encoded string"
        );
        let hex = parse_leaf(
            json!({"type": "bytes", "input_format": "hex"}),
            json!("7468697320697320612068657820656e636f64656420737472696e67"),
        )
        .unwrap();
        assert_eq!((&hex).as_bytes().unwrap(), b"this is a hex encoded string");
        assert_eq!(
            parse_leaf(json!({"type": "bytes"}), json!(2u64)).unwrap_err(),
            "expected base64 string, got `2`"
        );
        assert_eq!(
            parse_leaf(json!({"type": "bytes"}), json!("dEwerwer#!%")).unwrap_err(),
            "expected base64 string, got `dEwerwer#!%`: Invalid symbol 35, offset 8."
        );
        let arr = map_single_field(
            json!({"type": "array<bytes>"}),
            json!([
                "dGhpcyBpcyBhIGJhc2U2NCBlbmNvZGVkIHN0cmluZw==",
                "dGhpcyBpcyBhIGJhc2U2NCBlbmNvZGVkIHN0cmluZw=="
            ]),
        )
        .unwrap();
        let bytes_vec: Vec<&[u8]> = arr.iter().filter_map(|v| v.as_bytes()).collect();
        assert_eq!(
            bytes_vec,
            [
                b"this is a base64 encoded string".as_slice(),
                b"this is a base64 encoded string".as_slice(),
            ]
        );
    }

    #[test]
    fn test_tie_breaker_document_value() {
        let leaf_entry = MappingLeaf {
            field: Field::from_field_id(10),
            typ: LeafType::TieBreaker,
            cardinality: Cardinality::SingleValued,
            concatenate: Vec::new(),
        };
        for json_str in ["null", "42", "[1, 2]"] {
            let is_null = json_str == "null";
            for strict_mode in [false, true] {
                let borrowed_json_value: serde_json_borrow::Value =
                    serde_json::from_str(json_str).unwrap();
                let validation_result = leaf_entry.validate_from_json(
                    &borrowed_json_value,
                    strict_mode,
                    &["tie_breaker"],
                );
                let mapper: DocMapper = serde_json::from_value(json!({
                    "mode": if strict_mode { "strict" } else { "lenient" },
                    "field_mappings": [{"name": "tie_breaker", "type": "tie_breaker"}]
                }))
                .unwrap();
                let parsing_result =
                    mapper.doc_from_json_str(&format!(r#"{{"tie_breaker":{json_str}}}"#));
                if strict_mode && !is_null {
                    assert!(matches!(
                        validation_result,
                        Err(DocParsingError::ValueError(path, _)) if path == "tie_breaker"
                    ));
                    assert!(matches!(
                        parsing_result,
                        Err(DocParsingError::ValueError(path, _)) if path == "tie_breaker"
                    ));
                } else {
                    validation_result.unwrap();
                    let (_, doc) = parsing_result.unwrap();
                    assert_eq!(doc.len(), 0);
                }
            }
        }
    }

    #[test]
    fn test_field_path_for_field_name() {
        assert_eq!(super::build_field_path_from_str(""), Vec::<String>::new());
        assert_eq!(super::build_field_path_from_str("hello"), vec!["hello"]);
        assert_eq!(
            super::build_field_path_from_str("one.two.three"),
            vec!["one", "two", "three"]
        );
        assert_eq!(
            super::build_field_path_from_str(r"one\.two"),
            vec!["one.two"]
        );
        assert_eq!(
            super::build_field_path_from_str(r"one\.two.three"),
            vec!["one.two", "three"]
        );
        assert_eq!(super::build_field_path_from_str(r#"one."#), vec!["one"]);
        // Those are invalid field paths, but we check that it does not panic.
        // Issue #3538 is about validating field paths before trying to build the path.
        assert_eq!(super::build_field_path_from_str("\\."), vec!["."]);
        assert_eq!(super::build_field_path_from_str("a."), vec!["a"]);
        assert_eq!(super::build_field_path_from_str(".a"), vec!["", "a"]);
    }

    #[test]
    fn test_extract_val_from_tantivy_val() {
        let obj = TantivyValue::Object;
        fn array(val: impl IntoIterator<Item = impl Into<TantivyValue>>) -> TantivyValue {
            TantivyValue::Array(val.into_iter().map(Into::into).collect())
        }

        let mut sample = vec![obj(vec![
            (
                "some".to_string(),
                obj(vec![
                    (
                        "path".to_string(),
                        obj(vec![("with.dots".to_string(), 1u64.into())]),
                    ),
                    (
                        "other".to_string(),
                        obj(vec![("path".to_string(), array([2u64, 3]))]),
                    ),
                ]),
            ),
            ("short".to_string(), 4u64.into()),
        ])];

        assert_eq!(
            extract_val_from_tantivy_val(&["some", "other"], &mut sample),
            vec![obj(vec![("path".to_string(), array([2u64, 3]))])]
        );
        assert_eq!(
            extract_val_from_tantivy_val(&["some", "other"], &mut sample),
            Vec::new()
        );
        assert_eq!(
            extract_val_from_tantivy_val(&["some", "path", "with.dots"], &mut sample),
            vec![1u64.into()]
        );
        assert_eq!(
            extract_val_from_tantivy_val(&["some", "path", "with.dots"], &mut sample),
            Vec::new()
        );
        assert_eq!(
            extract_val_from_tantivy_val(&["short"], &mut sample),
            vec![4u64.into()]
        );
        assert_eq!(
            extract_val_from_tantivy_val(&["short"], &mut sample),
            Vec::new()
        );
    }

    #[test]
    fn test_add_key_to_vec_map() {
        let obj = TantivyValue::Object;
        fn array(val: impl IntoIterator<Item = impl Into<TantivyValue>>) -> TantivyValue {
            TantivyValue::Array(val.into_iter().map(Into::into).collect())
        }

        let mut map = Vec::new();

        add_key_to_vec_map(&mut map, "some.path.with\\.dots", vec![1u64.into()]);
        assert_eq!(
            map,
            &[(
                "some".to_string(),
                obj(vec![(
                    "path".to_string(),
                    obj(vec![("with.dots".to_string(), 1u64.into())])
                )])
            )]
        );

        add_key_to_vec_map(&mut map, "some.other.path", vec![2u64.into(), 3u64.into()]);
        assert_eq!(
            map,
            &[(
                "some".to_string(),
                obj(vec![
                    (
                        "path".to_string(),
                        obj(vec![("with.dots".to_string(), 1u64.into())])
                    ),
                    (
                        "other".to_string(),
                        obj(vec![("path".to_string(), array([2u64, 3]))])
                    ),
                ])
            )]
        );

        add_key_to_vec_map(&mut map, "short", vec![4u64.into()]);
        assert_eq!(
            map,
            &[
                (
                    "some".to_string(),
                    obj(vec![
                        (
                            "path".to_string(),
                            obj(vec![("with.dots".to_string(), 1u64.into())])
                        ),
                        (
                            "other".to_string(),
                            obj(vec![("path".to_string(), array([2u64, 3]))])
                        ),
                    ])
                ),
                ("short".to_string(), 4u64.into())
            ]
        );
    }
}
