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

//! Up-front document clustering for fresh splits.
//!
//! [`DocClusterer`] retains mapped [`MappedDoc`] instances in nested groups during split
//! collection and drains them into Tantivy in cluster order at finalization, avoiding post-hoc
//! document ID remapping and docstore rewrites.
//!
//! All [`MappedDoc`] entries pushed into a [`DocClusterer`] must belong to the same
//! [`QuickwitDocData`], so every object key shares a single canonical `u32` dictionary ID across
//! the split.
//!
//! Each entry in [`DocsClusteringConfig::group_by`] defines one grouping level from outermost to
//! innermost:
//! - [`ClusteringKey::Field`] groups by string values at a dot-separated JSON path on
//!   [`MappedDoc`]. Arrays use their first value. Missing and non-string values share an ignored
//!   bucket, which precedes string groups in ascending lexicographic order.
//! - [`ClusteringKey::Tokenized`] groups by the sequence of [`tokenizer::TokenType`] tags for the
//!   first `max_tokens` tokens (default 50) of the string value at a dot-separated JSON path,
//!   ordering values with identical token-type templates together and adjacent to shared prefixes.
//!   Missing and non-string values share an ignored bucket before tokenized groups.
//! - [`ClusteringKey::Structure`] groups by an order-independent 64-bit hash of the document's
//!   unique JSON leaf paths computed directly from interned `u32` key IDs (values, scalar types,
//!   and key order are ignored; arrays count as leaves; empty objects contribute no leaves),
//!   ordered by ascending hash.
//!
//! Documents within each leaf group retain arrival order.

#[cfg(test)]
mod tests;
mod tokenizer;

use std::hash::Hash;
use std::mem::size_of;

use hashbrown::HashMap as RawHashMap;
use quickwit_config::{ClusteringKey, DocsClusteringConfig};
use quickwit_doc_mapper::{
    ByteDictionary, MappedDoc, QuickwitDocData, QuickwitLeafValue, QuickwitValue,
};
use rustc_hash::FxBuildHasher;

const DEFAULT_MAX_GROUPING_TOKENS: usize = 50;

type FastMap<K, V> = RawHashMap<K, V, FxBuildHasher>;

struct PathLookup {
    segments: Vec<String>,
    // Resolved prefix of `segments` against the indexing window's shared `ByteDictionary`.
    key_ids: Vec<u32>,
}

impl PathLookup {
    fn new(path: &str) -> Self {
        let segments: Vec<String> = path.split('.').map(str::to_string).collect();
        let key_ids = Vec::with_capacity(segments.len());
        Self { segments, key_ids }
    }

    fn resolve(&mut self, dict: &ByteDictionary) -> Option<&[u32]> {
        while self.key_ids.len() < self.segments.len() {
            let key_id = dict.lookup_key_id(&self.segments[self.key_ids.len()])?;
            self.key_ids.push(key_id);
        }
        Some(&self.key_ids)
    }
}

enum Grouping {
    Field { path: PathLookup },
    Tokenized { path: PathLookup, max_tokens: usize },
    Structure,
}

fn extract_str<'a>(value: QuickwitValue<'a>, path: &[u32]) -> Option<QuickwitLeafValue<'a>> {
    match value {
        QuickwitValue::Array(array) => array.first().and_then(|value| extract_str(value, path)),
        QuickwitValue::Object(object) => {
            let (&key_id, rest) = path.split_first()?;
            object
                .get_by_id(key_id)
                .and_then(|value| extract_str(value, rest))
        }
        QuickwitValue::Leaf(
            leaf @ (QuickwitLeafValue::String(_) | QuickwitLeafValue::InlineString(_)),
        ) if path.is_empty() => Some(leaf),
        QuickwitValue::Leaf(_) => None,
    }
}

#[derive(Default)]
enum Children {
    #[default]
    Empty,
    /// `ClusteringKey::Field`: interned values keyed by `u32` dict_id (zero string reads or
    /// allocations during `push`), plus a lazily allocated overflow map for non-interned inline
    /// strings. Invariant: within one `QuickwitDocData`, a string value is either always interned
    /// under one `u32` ID or always inline, so `interned` and `inline` have disjoint string keys.
    Field {
        interned: FastMap<u32, GroupNode>,
        inline: Option<Box<FastMap<Box<str>, GroupNode>>>,
    },
    /// `ClusteringKey::Tokenized`: token-type byte sequence.
    Bytes(FastMap<Box<[u8]>, GroupNode>),
    /// `ClusteringKey::Structure`: 64-bit structure hash.
    Structure(FastMap<u64, GroupNode>),
}

#[derive(Default)]
struct GroupNode {
    children: Children,
    // Keep ignored values separate so the empty string / empty token pattern still has its own
    // group.
    ignored: Option<Box<GroupNode>>,
    documents: Vec<MappedDoc>,
}

#[inline]
fn reserve_for_insert<K: Eq + Hash, V>(map: &mut FastMap<K, V>, mem_usage: &mut usize) {
    if map.len() == map.capacity() {
        let alloc_before = map.allocation_size();
        map.reserve(1);
        *mem_usage += map.allocation_size() - alloc_before;
    }
}

impl GroupNode {
    fn ignored_child(&mut self, mem_usage: &mut usize) -> &mut Self {
        self.ignored.get_or_insert_with(|| {
            *mem_usage += size_of::<Self>();
            Box::default()
        })
    }

    fn drain<E>(
        self,
        dict: &ByteDictionary,
        visit_group: &mut impl FnMut(Vec<MappedDoc>) -> Result<(), E>,
    ) -> Result<(), E> {
        if !self.documents.is_empty() {
            visit_group(self.documents)?;
        }
        if let Some(ignored) = self.ignored {
            ignored.drain(dict, visit_group)?;
        }
        match self.children {
            Children::Empty => {}
            Children::Field { interned, inline } => {
                enum FieldKey {
                    Interned(u32),
                    Inline(Box<str>),
                }
                impl FieldKey {
                    fn as_str<'a>(&'a self, dict: &'a ByteDictionary) -> &'a str {
                        match self {
                            Self::Interned(id) => dict.get_str(*id),
                            Self::Inline(text) => text,
                        }
                    }
                }
                let inline_len = inline.as_ref().map(|map| map.len()).unwrap_or(0);
                let mut children: Vec<(FieldKey, Self)> =
                    Vec::with_capacity(interned.len() + inline_len);
                children.extend(
                    interned
                        .into_iter()
                        .map(|(id, child)| (FieldKey::Interned(id), child)),
                );
                if let Some(inline) = inline {
                    children.extend(
                        inline
                            .into_iter()
                            .map(|(text, child)| (FieldKey::Inline(text), child)),
                    );
                }
                children.sort_unstable_by(|(left, _), (right, _)| {
                    left.as_str(dict).cmp(right.as_str(dict))
                });
                for (_, child) in children {
                    child.drain(dict, visit_group)?;
                }
            }
            Children::Bytes(map) => {
                // Collecting drops the hash table before visiting children.
                let mut children: Vec<_> = map.into_iter().collect();
                children.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
                for (_, child) in children {
                    child.drain(dict, visit_group)?;
                }
            }
            Children::Structure(map) => {
                let mut children: Vec<_> = map.into_iter().collect();
                children.sort_unstable_by_key(|&(hash, _)| hash);
                for (_, child) in children {
                    child.drain(dict, visit_group)?;
                }
            }
        }
        Ok(())
    }
}

/// Buffers mapped [`MappedDoc`] instances in cluster order until split finalization.
///
/// All documents pushed into a [`DocClusterer`] must belong to the same [`QuickwitDocData`].
pub struct DocClusterer {
    grouping: Vec<Grouping>,
    root: GroupNode,
    token_buf: Vec<u8>,
    mem_usage: usize,
}

impl DocClusterer {
    /// Validates `config` and initializes a clusterer.
    pub fn new(config: &DocsClusteringConfig) -> anyhow::Result<Self> {
        config.validate()?;
        let grouping: Vec<Grouping> = config
            .group_by
            .iter()
            .map(|key| match key {
                ClusteringKey::Field(path) => Grouping::Field {
                    path: PathLookup::new(path),
                },
                ClusteringKey::Tokenized { path, max_tokens } => Grouping::Tokenized {
                    path: PathLookup::new(path),
                    max_tokens: max_tokens.unwrap_or(DEFAULT_MAX_GROUPING_TOKENS),
                },
                ClusteringKey::Structure => Grouping::Structure,
            })
            .collect();
        Ok(Self {
            grouping,
            root: GroupNode::default(),
            token_buf: Vec::new(),
            mem_usage: size_of::<Self>(),
        })
    }

    /// Retains `document` in its cluster group and updates the retained memory estimate.
    ///
    /// `document` must belong to `data`, and every push to this clusterer must share the same
    /// `data` instance.
    pub fn push(&mut self, document: MappedDoc, data: &QuickwitDocData) {
        self.mem_usage += document.bindings_mem_usage();
        let root = QuickwitValue::Object(document.as_object(data));
        let dict = data.dictionary();
        let mut node = &mut self.root;
        for key in &mut self.grouping {
            node = match key {
                Grouping::Field { path } => {
                    match path.resolve(dict).and_then(|ids| extract_str(root, ids)) {
                        Some(leaf) => {
                            if matches!(node.children, Children::Empty) {
                                node.children = Children::Field {
                                    interned: FastMap::default(),
                                    inline: None,
                                };
                            }
                            let Children::Field { interned, inline } = &mut node.children else {
                                unreachable!("mismatched clustering key kind at level");
                            };
                            match leaf {
                                QuickwitLeafValue::String(dict_id) => {
                                    reserve_for_insert(interned, &mut self.mem_usage);
                                    interned.entry(dict_id).or_default()
                                }
                                QuickwitLeafValue::InlineString(text) => {
                                    let map = inline.get_or_insert_with(|| {
                                        self.mem_usage += size_of::<FastMap<Box<str>, GroupNode>>();
                                        Box::default()
                                    });
                                    reserve_for_insert(map, &mut self.mem_usage);
                                    map.entry_ref(text).or_insert_with(|| {
                                        self.mem_usage += text.len();
                                        GroupNode::default()
                                    })
                                }
                                _ => unreachable!("extract_str only yields string leaves"),
                            }
                        }
                        None => node.ignored_child(&mut self.mem_usage),
                    }
                }
                Grouping::Tokenized { path, max_tokens } => {
                    match path
                        .resolve(dict)
                        .and_then(|ids| extract_str(root, ids))
                        .and_then(|leaf| leaf.as_str(dict))
                    {
                        Some(text) => {
                            self.token_buf.clear();
                            self.token_buf.extend(
                                tokenizer::tokenize(text)
                                    .take(*max_tokens)
                                    .map(|token_type| token_type as u8),
                            );
                            if matches!(node.children, Children::Empty) {
                                node.children = Children::Bytes(FastMap::default());
                            }
                            let Children::Bytes(map) = &mut node.children else {
                                unreachable!("mismatched clustering key kind at level");
                            };
                            reserve_for_insert(map, &mut self.mem_usage);
                            map.entry_ref(self.token_buf.as_slice()).or_insert_with(|| {
                                self.mem_usage += self.token_buf.len();
                                GroupNode::default()
                            })
                        }
                        None => node.ignored_child(&mut self.mem_usage),
                    }
                }
                Grouping::Structure => {
                    if matches!(node.children, Children::Empty) {
                        node.children = Children::Structure(FastMap::default());
                    }
                    let Children::Structure(map) = &mut node.children else {
                        unreachable!("mismatched clustering key kind at level");
                    };
                    reserve_for_insert(map, &mut self.mem_usage);
                    map.entry(document.structure_hash()).or_default()
                }
            };
        }
        let capacity = node.documents.capacity();
        node.documents.push(document);
        self.mem_usage += (node.documents.capacity() - capacity) * size_of::<MappedDoc>();
    }

    /// Estimated retained memory across buffered document bindings and grouping structures.
    /// Does not include the shared [`QuickwitDocData`], which is accounted for once by the caller.
    pub fn mem_usage(&self) -> usize {
        self.mem_usage + self.token_buf.capacity()
    }

    /// Consumes the clusterer and visits each leaf group of documents in cluster order.
    pub fn drain<E>(
        self,
        dict: &ByteDictionary,
        visit_group: &mut impl FnMut(Vec<MappedDoc>) -> Result<(), E>,
    ) -> Result<(), E> {
        self.root.drain(dict, visit_group)
    }
}
