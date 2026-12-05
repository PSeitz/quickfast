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

use std::net::IpAddr;

use itertools::Itertools;
use tantivy::schema::{Field, IntoIpv6Addr};

use super::{
    LeafType, MappingLeaf, MappingNode, MappingTree, NumVal, check_supplied_tie_breaker_value,
};
use crate::QuickwitValue::Leaf;
use crate::quickwit_doc::QuickwitLeafValue::{Null, U64};
use crate::quickwit_doc::{
    ByteDictionary, ComputedLeaf, FieldBindings, QuickwitLeafValue, QuickwitObject, decode_value,
    read_u32, value_encoded_len,
};
use crate::{Cardinality, DocParsingError, ModeType, QuickwitValue};

// Paths store key IDs because converting a leaf can grow the dictionary during traversal.
fn field_name(path: &[u32], leaf_key: u32, dictionary: &ByteDictionary) -> String {
    path.iter()
        .copied()
        .chain([leaf_key])
        .map(|id| dictionary.get_str(id))
        .join(".")
}

const CACHE_UNRESOLVED: u32 = 0;
const CACHE_NOT_FOUND: u32 = 1;
const CACHE_BRANCH_OFFSET: u32 = 2;

/// Per-dictionary cache mapping `(MappingNode::node_id, key_id)` to a direct branch index.
///
/// Must be cleared whenever the associated [`ByteDictionary`] is reset.
#[derive(Default)]
pub(crate) struct MappingKeyCache {
    mapper_instance_id: u64,
    // Indexed by `[node_id][key_id]`: 0 = unresolved, 1 = absent, 2 + idx = branch idx.
    nodes: Vec<Vec<u32>>,
}

impl MappingKeyCache {
    #[inline]
    pub(crate) fn clear(&mut self) {
        self.mapper_instance_id = 0;
        for node_cache in &mut self.nodes {
            node_cache.clear();
        }
    }

    #[inline]
    pub(crate) fn prepare(&mut self, mapper_instance_id: u64, num_nodes: usize) {
        if self.mapper_instance_id != mapper_instance_id {
            self.mapper_instance_id = mapper_instance_id;
            for node_cache in &mut self.nodes {
                node_cache.clear();
            }
            if self.nodes.len() < num_nodes {
                self.nodes.resize_with(num_nodes, Vec::new);
            }
        }
    }

    #[inline]
    fn resolve<'a>(
        &mut self,
        node: &'a MappingNode,
        key_id: u32,
        dictionary: &ByteDictionary,
    ) -> Option<&'a MappingTree> {
        let node_cache = &mut self.nodes[node.node_id as usize];
        let slot_idx = key_id as usize;
        if let Some(&entry) = node_cache.get(slot_idx)
            && entry != CACHE_UNRESOLVED
        {
            return (entry >= CACHE_BRANCH_OFFSET)
                .then(|| node.branch_at(entry - CACHE_BRANCH_OFFSET));
        }
        self.resolve_cold(node, key_id, dictionary)
    }

    #[cold]
    fn resolve_cold<'a>(
        &mut self,
        node: &'a MappingNode,
        key_id: u32,
        dictionary: &ByteDictionary,
    ) -> Option<&'a MappingTree> {
        let node_cache = &mut self.nodes[node.node_id as usize];
        let slot_idx = key_id as usize;
        if node_cache.len() <= slot_idx {
            node_cache.resize(slot_idx + 1, CACHE_UNRESOLVED);
        }
        match node.branch_index(dictionary.get_str(key_id)) {
            Some(branch_idx) => {
                node_cache[slot_idx] = CACHE_BRANCH_OFFSET + branch_idx;
                Some(node.branch_at(branch_idx))
            }
            None => {
                node_cache[slot_idx] = CACHE_NOT_FOUND;
                None
            }
        }
    }
}

impl MappingNode {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::doc_mapper) fn map_tantivy_fields(
        &self,
        object: QuickwitObject<'_>,
        dictionary: &mut ByteDictionary,
        key_cache: &mut MappingKeyCache,
        mode: ModeType,
        path: &mut Vec<u32>,
        bindings: &mut FieldBindings,
    ) -> Result<(), DocParsingError> {
        let (mut body, mut offset) = object.raw_parts();
        while !body.is_empty() {
            let key = read_u32(body);
            let entry_offset = offset;
            let value_offset = offset + 4;
            let val_slice = &body[4..];
            let value_size = match key_cache.resolve(self, key, dictionary) {
                None if mode == ModeType::Strict => {
                    return Err(DocParsingError::NoSuchFieldInSchema(field_name(
                        path, key, dictionary,
                    )));
                }
                None => {
                    if mode == ModeType::Dynamic {
                        bindings.push_dynamic_whole(entry_offset);
                    }
                    value_encoded_len(val_slice)
                }
                Some(branch) => {
                    let (value, value_size) = decode_value(val_slice, value_offset);
                    match branch {
                        MappingTree::Leaf(leaf) => {
                            leaf.bind_values(
                                value,
                                value_offset,
                                dictionary,
                                mode,
                                path,
                                key,
                                bindings,
                            )?;
                        }
                        MappingTree::Node(node) => match value {
                            QuickwitValue::Object(child) => {
                                path.push(key);
                                let header = (mode == ModeType::Dynamic)
                                    .then(|| bindings.begin_dynamic_object(key));
                                let res = node.map_tantivy_fields(
                                    child, dictionary, key_cache, mode, path, bindings,
                                );
                                path.pop();
                                res?;
                                if let Some(header) = header {
                                    bindings.end_dynamic_object(header);
                                }
                            }
                            QuickwitValue::Array(items)
                                if items.iter().all(|item| matches!(item, Leaf(Null))) => {}
                            Leaf(Null) => {}
                            _ => {
                                return Err(DocParsingError::ValueError(
                                    field_name(path, key, dictionary),
                                    format!(
                                        "expected an JSON object, got {}",
                                        format_quickwit_value(value, dictionary)
                                    ),
                                ));
                            }
                        },
                    }
                    value_size
                }
            };
            let step = 4 + value_size;
            body = &body[step..];
            offset += step as u32;
        }
        Ok(())
    }

    // Dynamic contributions follow all explicitly mapped values in a concatenate field.
    pub(in crate::doc_mapper) fn concatenate_dynamic(
        &self,
        object: QuickwitObject<'_>,
        dictionary: &ByteDictionary,
        key_cache: &mut MappingKeyCache,
        fields: &[Field],
        bindings: &mut FieldBindings,
    ) {
        for (key, _, value_offset, value) in object.entries() {
            match (key_cache.resolve(self, key, dictionary), value) {
                (None, _) => bind_json_primitives(value, value_offset, fields, bindings),
                (Some(MappingTree::Node(node)), QuickwitValue::Object(child)) => {
                    node.concatenate_dynamic(child, dictionary, key_cache, fields, bindings)
                }
                _ => (),
            }
        }
    }
}

impl MappingLeaf {
    #[allow(clippy::too_many_arguments)]
    fn bind_values(
        &self,
        value: QuickwitValue<'_>,
        value_offset: u32,
        dictionary: &mut ByteDictionary,
        mode: ModeType,
        path: &[u32],
        key: u32,
        bindings: &mut FieldBindings,
    ) -> Result<(), DocParsingError> {
        if matches!(self.typ, LeafType::TieBreaker) {
            return check_supplied_tie_breaker_value(
                matches!(value, Leaf(Null)),
                mode == ModeType::Strict,
                field_name(path, key, dictionary),
            );
        }
        match value {
            QuickwitValue::Array(items) => {
                if self.cardinality == Cardinality::SingleValued {
                    return Err(DocParsingError::MultiValuesNotSupported(field_name(
                        path, key, dictionary,
                    )));
                }
                for (item_offset, item) in items.entries() {
                    self.bind_item(item, item_offset, dictionary, path, key, bindings)?;
                }
            }
            scalar => {
                self.bind_item(scalar, value_offset, dictionary, path, key, bindings)?;
            }
        }
        Ok(())
    }

    fn bind_item(
        &self,
        item: QuickwitValue<'_>,
        item_offset: u32,
        dictionary: &mut ByteDictionary,
        path: &[u32],
        key: u32,
        bindings: &mut FieldBindings,
    ) -> Result<(), DocParsingError> {
        if matches!(item, Leaf(Null)) {
            return Ok(());
        }
        let target_fields = self.concatenate.iter().copied().chain([self.field]);
        let converted = self
            .typ
            .convert_quickwit_value(item, dictionary)
            .map_err(|err| DocParsingError::ValueError(field_name(path, key, dictionary), err))?;
        if let Some(converted) = converted {
            for field in target_fields {
                bindings.bind_computed(field, converted);
            }
            return Ok(());
        }
        if matches!(self.typ, LeafType::Json(_)) {
            if !self.concatenate.is_empty() {
                bind_json_primitives(item, item_offset, &self.concatenate, bindings);
            }
            bindings.bind(self.field, item_offset, true);
        } else {
            for field in target_fields {
                bindings.bind(field, item_offset, false);
            }
        }
        Ok(())
    }
}

impl LeafType {
    /// `None` binds the original value. Only a change of type requires a new value.
    pub(super) fn convert_quickwit_value(
        &self,
        value: QuickwitValue<'_>,
        dictionary: &mut ByteDictionary,
    ) -> Result<Option<ComputedLeaf>, String> {
        use QuickwitLeafValue as Scalar;
        if let Leaf(Scalar::Str(text)) = value
            && !matches!(self, Self::Bool(_) | Self::Json(_))
        {
            let converted = match self {
                Self::Text(_) => return Ok(None),
                Self::I64(opt) => ComputedLeaf::I64(i64::from_numeric_string(text, opt.coerce)?),
                Self::U64(opt) => ComputedLeaf::U64(u64::from_numeric_string(text, opt.coerce)?),
                Self::F64(opt) => ComputedLeaf::F64(f64::from_numeric_string(text, opt.coerce)?),
                Self::DateTime(opt) => ComputedLeaf::DateTime(opt.parse_str(text)?),
                Self::Bytes(opt) => {
                    let bytes = opt.input_format.parse_str(text)?;
                    ComputedLeaf::Bytes(dictionary.intern(&bytes))
                }
                Self::IpAddr(_) => {
                    let ip = text
                        .parse::<IpAddr>()
                        .map_err(|err| format!("failed to parse IP address `{text}`: {err}"))?;
                    ComputedLeaf::IpAddr(dictionary.intern(&ip.into_ipv6_addr().octets()))
                }
                Self::TieBreaker => unreachable!("tie breakers are generated, not converted"),
                Self::Bool(_) | Self::Json(_) => unreachable!(),
            };
            return Ok(Some(converted));
        }
        let converted = match (self, value) {
            (Self::Bool(_), Leaf(Scalar::Bool(_)))
            | (Self::I64(_), Leaf(Scalar::I64(_)))
            | (Self::U64(_), Leaf(Scalar::U64(_)))
            | (Self::F64(_), Leaf(Scalar::F64(_)))
            | (Self::Json(_), QuickwitValue::Object(_)) => return Ok(None),
            (Self::I64(_), Leaf(Scalar::U64(num))) => ComputedLeaf::I64(
                i64::try_from(num)
                    .map_err(|_| format!("expected i64, got inconvertible JSON number `{num}`"))?,
            ),
            (Self::U64(_), Leaf(Scalar::I64(num))) => ComputedLeaf::U64(
                u64::try_from(num)
                    .map_err(|_| format!("expected u64, got inconvertible JSON number `{num}`"))?,
            ),
            (Self::F64(_), Leaf(Scalar::I64(num))) => ComputedLeaf::F64(num as f64),
            (Self::F64(_), Leaf(Scalar::U64(num))) => ComputedLeaf::F64(num as f64),
            (Self::I64(_), Leaf(Scalar::F64(num))) => {
                return Err(format!(
                    "expected i64, got inconvertible JSON number `{num:?}`"
                ));
            }
            (Self::U64(_), Leaf(Scalar::F64(num))) => {
                return Err(format!(
                    "expected u64, got inconvertible JSON number `{num:?}`"
                ));
            }
            (Self::DateTime(opt), Leaf(Scalar::I64(ts))) => {
                ComputedLeaf::DateTime(opt.parse_timestamp_int(ts)?)
            }
            (Self::DateTime(opt), Leaf(Scalar::U64(ts))) => {
                ComputedLeaf::DateTime(if let Ok(ts_i64) = i64::try_from(ts) {
                    opt.parse_timestamp_int(ts_i64)?
                } else {
                    opt.parse_timestamp_float(ts as f64)?
                })
            }
            (Self::DateTime(opt), Leaf(Scalar::F64(ts))) => {
                ComputedLeaf::DateTime(opt.parse_timestamp_float(ts)?)
            }
            (Self::TieBreaker, _) => unreachable!("tie breakers are generated, not converted"),
            _ => {
                let got = format_quickwit_value(value, dictionary);
                let message = match self {
                    Self::Text(_) | Self::IpAddr(_) => format!("expected string, got `{got}`"),
                    Self::Bool(_) => format!("expected boolean, got `{got}`"),
                    Self::Json(_) => format!("expected object, got `{got}`"),
                    Self::Bytes(opt) => {
                        format!("expected {} string, got `{got}`", opt.input_format.as_str())
                    }
                    Self::I64(opt) | Self::U64(opt) | Self::F64(opt) => {
                        if opt.coerce {
                            format!("expected JSON number or string, got `{got}`")
                        } else {
                            format!("expected JSON number, got `{got}`")
                        }
                    }
                    Self::DateTime(_) => format!(
                        "failed to parse datetime: expected a float, integer, or string, got \
                         `{got}`"
                    ),
                    Self::TieBreaker => unreachable!(),
                };
                return Err(message);
            }
        };
        Ok(Some(converted))
    }
}

// Concatenate indexes primitive JSON values. Unlike JSON object fields it keeps RFC3339 strings
// as text; positive integers that fit i64 use Tantivy's signed JSON number representation.
fn bind_json_primitives(
    value: QuickwitValue<'_>,
    value_offset: u32,
    fields: &[Field],
    bindings: &mut FieldBindings,
) {
    match value {
        QuickwitValue::Array(items) => {
            for (child_offset, child) in items.entries() {
                bind_json_primitives(child, child_offset, fields, bindings);
            }
        }
        QuickwitValue::Object(object) => {
            for (_, _, child_offset, child) in object.entries() {
                bind_json_primitives(child, child_offset, fields, bindings);
            }
        }
        Leaf(Null) => {}
        Leaf(leaf) => {
            let is_json = matches!(leaf, U64(_));
            for &field in fields {
                bindings.bind(field, value_offset, is_json);
            }
        }
    }
}

fn format_quickwit_value(value: QuickwitValue<'_>, dictionary: &ByteDictionary) -> String {
    match value {
        QuickwitValue::Array(items) => format!(
            "[{}]",
            items
                .iter()
                .map(|item| format_quickwit_value(item, dictionary))
                .join(",")
        ),
        QuickwitValue::Object(object) => format!(
            "{{{}}}",
            object
                .iter(dictionary)
                .map(|(key, val)| format!("{key:?}:{}", format_quickwit_value(val, dictionary)))
                .join(",")
        ),
        Leaf(QuickwitLeafValue::I64(num)) => num.to_string(),
        Leaf(QuickwitLeafValue::U64(num)) => num.to_string(),
        Leaf(QuickwitLeafValue::F64(num)) => format!("{num:?}"),
        Leaf(QuickwitLeafValue::Bool(boolean)) => boolean.to_string(),
        Leaf(Null) => "null".to_string(),
        Leaf(QuickwitLeafValue::Str(text)) => format!("{text:?}"),
    }
}
