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
use hashbrown::hash_map::{Entry, EntryRef};
use quickwit_config::{ClusteringKey, DocsClusteringConfig};
use quickwit_doc_mapper::{
    ByteDictionary, MappedDoc, QuickwitDocData, QuickwitLeafValue, QuickwitObject, QuickwitValue,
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

    fn mem_usage(&self) -> usize {
        self.segments.capacity() * size_of::<String>()
            + self.segments.iter().map(String::capacity).sum::<usize>()
            + self.key_ids.capacity() * size_of::<u32>()
    }
}

enum Grouping {
    Field { path: PathLookup },
    Tokenized { path: PathLookup, max_tokens: usize },
    Structure,
}

#[derive(Debug, Eq, PartialEq)]
enum GroupKey<'a> {
    Ignored,
    FieldDictId(u32),
    FieldInline(&'a str),
    Tokenized { text: &'a str, max_tokens: usize },
    Structure(u64),
}

#[derive(Clone, Copy)]
enum ExtractedStr<'a> {
    DictId(u32),
    Inline(&'a str),
}

impl<'a> ExtractedStr<'a> {
    #[inline]
    fn as_str(self, dict: &'a ByteDictionary) -> &'a str {
        match self {
            Self::DictId(id) => dict.get_str(id),
            Self::Inline(text) => text,
        }
    }
}

fn extract_str<'a>(value: QuickwitValue<'a>, path: &[u32]) -> Option<ExtractedStr<'a>> {
    match value {
        QuickwitValue::Array(array) => array.first().and_then(|value| extract_str(value, path)),
        QuickwitValue::Object(object) => {
            let (&key_id, rest) = path.split_first()?;
            object
                .get_by_id(key_id)
                .and_then(|value| extract_str(value, rest))
        }
        QuickwitValue::Leaf(_) if !path.is_empty() => None,
        QuickwitValue::Leaf(QuickwitLeafValue::String(id)) => Some(ExtractedStr::DictId(id)),
        QuickwitValue::Leaf(QuickwitLeafValue::InlineString(text)) => {
            Some(ExtractedStr::Inline(text))
        }
        QuickwitValue::Leaf(_) => None,
    }
}

#[derive(Default)]
enum Children<T> {
    #[default]
    Empty,
    /// `ClusteringKey::Field`: interned values keyed by `u32` dict_id (zero string reads or
    /// allocations during `push`), plus a lazily allocated overflow map for non-interned inline
    /// strings. Invariant: within one `QuickwitDocData`, a string value is either always interned
    /// under one `u32` ID or always inline, so `interned` and `inline` have disjoint string keys.
    Field {
        interned: FastMap<u32, GroupNode<T>>,
        inline: Option<Box<FastMap<Box<str>, GroupNode<T>>>>,
    },
    /// `ClusteringKey::Tokenized`: token-type byte sequence.
    Bytes(FastMap<Box<[u8]>, GroupNode<T>>),
    /// `ClusteringKey::Structure`: 64-bit structure hash.
    Structure(FastMap<u64, GroupNode<T>>),
}

struct GroupNode<T> {
    children: Children<T>,
    // Keep ignored values separate so the empty string / empty token pattern still has its own
    // group.
    ignored: Option<Box<GroupNode<T>>>,
    documents: Vec<T>,
}

impl<T> Default for GroupNode<T> {
    fn default() -> Self {
        Self {
            children: Children::Empty,
            ignored: None,
            documents: Vec::new(),
        }
    }
}

#[inline]
fn reserve_for_insert<K: Eq + Hash, V>(map: &mut FastMap<K, V>, mem_usage: &mut usize) {
    if map.len() == map.capacity() {
        let alloc_before = map.allocation_size();
        map.reserve(1);
        *mem_usage += map.allocation_size() - alloc_before;
    }
}

impl<T> GroupNode<T> {
    // Locate the leaf before moving the document whose keys we borrow.
    fn leaf<'a>(
        &mut self,
        mut group_keys: impl Iterator<Item = GroupKey<'a>>,
        token_buf: &mut Vec<u8>,
        mem_usage: &mut usize,
    ) -> &mut Vec<T> {
        let Some(key) = group_keys.next() else {
            return &mut self.documents;
        };
        let child = match key {
            GroupKey::Ignored => self.ignored.get_or_insert_with(|| {
                *mem_usage += size_of::<Self>();
                Box::default()
            }),
            GroupKey::FieldDictId(dict_id) => {
                if matches!(self.children, Children::Empty) {
                    self.children = Children::Field {
                        interned: FastMap::default(),
                        inline: None,
                    };
                }
                let Children::Field { interned, .. } = &mut self.children else {
                    unreachable!("mismatched clustering key kind at level");
                };
                reserve_for_insert(interned, mem_usage);
                match interned.entry(dict_id) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(Self::default()),
                }
            }
            GroupKey::FieldInline(text) => {
                if matches!(self.children, Children::Empty) {
                    self.children = Children::Field {
                        interned: FastMap::default(),
                        inline: None,
                    };
                }
                let Children::Field { inline, .. } = &mut self.children else {
                    unreachable!("mismatched clustering key kind at level");
                };
                let map = inline.get_or_insert_with(|| {
                    *mem_usage += size_of::<FastMap<Box<str>, Self>>();
                    Box::default()
                });
                reserve_for_insert(map, mem_usage);
                match map.entry_ref(text) {
                    EntryRef::Occupied(entry) => entry.into_mut(),
                    EntryRef::Vacant(entry) => {
                        *mem_usage += text.len();
                        entry.insert(Self::default())
                    }
                }
            }
            GroupKey::Tokenized { text, max_tokens } => {
                token_buf.clear();
                token_buf.extend(
                    tokenizer::tokenize(text)
                        .take(max_tokens)
                        .map(|span| span.token_type as u8),
                );
                if matches!(self.children, Children::Empty) {
                    self.children = Children::Bytes(FastMap::default());
                }
                let Children::Bytes(map) = &mut self.children else {
                    unreachable!("mismatched clustering key kind at level");
                };
                reserve_for_insert(map, mem_usage);
                match map.entry_ref(token_buf.as_slice()) {
                    EntryRef::Occupied(entry) => entry.into_mut(),
                    EntryRef::Vacant(entry) => {
                        *mem_usage += token_buf.len();
                        entry.insert(Self::default())
                    }
                }
            }
            GroupKey::Structure(hash) => {
                if matches!(self.children, Children::Empty) {
                    self.children = Children::Structure(FastMap::default());
                }
                let Children::Structure(map) = &mut self.children else {
                    unreachable!("mismatched clustering key kind at level");
                };
                reserve_for_insert(map, mem_usage);
                match map.entry(hash) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(Self::default()),
                }
            }
        };
        child.leaf(group_keys, token_buf, mem_usage)
    }

    fn collect_group_sizes(&self, dict: &ByteDictionary, sizes: &mut Vec<usize>) {
        if !self.documents.is_empty() {
            sizes.push(self.documents.len());
        }
        if let Some(ignored) = &self.ignored {
            ignored.collect_group_sizes(dict, sizes);
        }
        match &self.children {
            Children::Empty => {}
            Children::Field { interned, inline } => {
                let inline_len = inline.as_ref().map(|map| map.len()).unwrap_or(0);
                let mut children: Vec<(&str, &Self)> =
                    Vec::with_capacity(interned.len() + inline_len);
                children.extend(
                    interned
                        .iter()
                        .map(|(&id, child)| (dict.get_str(id), child)),
                );
                if let Some(inline) = inline {
                    children.extend(inline.iter().map(|(key, child)| (key.as_ref(), child)));
                }
                children.sort_unstable_by_key(|&(key, _)| key);
                for (_, child) in children {
                    child.collect_group_sizes(dict, sizes);
                }
            }
            Children::Bytes(map) => {
                let mut children: Vec<(&[u8], &Self)> =
                    map.iter().map(|(k, v)| (k.as_ref(), v)).collect();
                children.sort_unstable_by_key(|&(key, _)| key);
                for (_, child) in children {
                    child.collect_group_sizes(dict, sizes);
                }
            }
            Children::Structure(map) => {
                let mut children: Vec<(u64, &Self)> = map.iter().map(|(&k, v)| (k, v)).collect();
                children.sort_unstable_by_key(|&(key, _)| key);
                for (_, child) in children {
                    child.collect_group_sizes(dict, sizes);
                }
            }
        }
    }

    fn drain<E>(
        self,
        dict: &ByteDictionary,
        visit: &mut impl FnMut(T) -> Result<(), E>,
    ) -> Result<(), E> {
        for document in self.documents {
            visit(document)?;
        }
        if let Some(ignored) = self.ignored {
            ignored.drain(dict, visit)?;
        }
        match self.children {
            Children::Empty => {}
            Children::Field { interned, inline } => match inline {
                None => {
                    let mut children: Vec<(u32, Self)> = interned.into_iter().collect();
                    children.sort_unstable_by_key(|&(id, _)| dict.get_str(id));
                    for (_, child) in children {
                        child.drain(dict, visit)?;
                    }
                }
                Some(inline) => {
                    enum FieldEntry<T> {
                        Interned(u32, GroupNode<T>),
                        Inline(Box<str>, GroupNode<T>),
                    }
                    impl<T> FieldEntry<T> {
                        fn as_str<'a>(&'a self, dict: &'a ByteDictionary) -> &'a str {
                            match self {
                                Self::Interned(id, _) => dict.get_str(*id),
                                Self::Inline(text, _) => text,
                            }
                        }
                    }
                    let mut children: Vec<FieldEntry<T>> =
                        Vec::with_capacity(interned.len() + inline.len());
                    children.extend(
                        interned
                            .into_iter()
                            .map(|(id, child)| FieldEntry::Interned(id, child)),
                    );
                    children.extend(
                        inline
                            .into_iter()
                            .map(|(text, child)| FieldEntry::Inline(text, child)),
                    );
                    children
                        .sort_unstable_by(|left, right| left.as_str(dict).cmp(right.as_str(dict)));
                    for entry in children {
                        let child = match entry {
                            FieldEntry::Interned(_, child) | FieldEntry::Inline(_, child) => child,
                        };
                        child.drain(dict, visit)?;
                    }
                }
            },
            Children::Bytes(map) => {
                // Collecting drops the hash table before visiting children.
                let mut children: Vec<_> = map.into_iter().collect();
                children.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
                for (_, child) in children {
                    child.drain(dict, visit)?;
                }
            }
            Children::Structure(map) => {
                let mut children: Vec<_> = map.into_iter().collect();
                children.sort_unstable_by_key(|&(hash, _)| hash);
                for (_, child) in children {
                    child.drain(dict, visit)?;
                }
            }
        }
        Ok(())
    }
}

fn build_grouping(keys: &[ClusteringKey]) -> Vec<Grouping> {
    keys.iter()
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
        .collect()
}

fn group_keys<'a>(
    grouping: &'a mut [Grouping],
    root_object: QuickwitObject<'a>,
    structure_hash: u64,
    dict: &'a ByteDictionary,
) -> impl Iterator<Item = GroupKey<'a>> + 'a {
    let root = QuickwitValue::Object(root_object);
    grouping.iter_mut().map(move |key| match key {
        Grouping::Field { path } => path
            .resolve(dict)
            .and_then(|ids| extract_str(root, ids))
            .map(|extracted| match extracted {
                ExtractedStr::DictId(id) => GroupKey::FieldDictId(id),
                ExtractedStr::Inline(text) => GroupKey::FieldInline(text),
            })
            .unwrap_or(GroupKey::Ignored),
        Grouping::Tokenized { path, max_tokens } => path
            .resolve(dict)
            .and_then(|ids| extract_str(root, ids))
            .map(|extracted| GroupKey::Tokenized {
                text: extracted.as_str(dict),
                max_tokens: *max_tokens,
            })
            .unwrap_or(GroupKey::Ignored),
        Grouping::Structure => GroupKey::Structure(structure_hash),
    })
}

/// Buffers mapped [`MappedDoc`] instances in cluster order until split finalization.
///
/// All documents pushed into a [`DocClusterer`] must belong to the same [`QuickwitDocData`].
pub struct DocClusterer {
    grouping: Vec<Grouping>,
    root: GroupNode<MappedDoc>,
    token_buf: Vec<u8>,
    mem_usage: usize,
}

impl DocClusterer {
    /// Validates `config` and initializes a clusterer.
    pub fn new(config: &DocsClusteringConfig) -> anyhow::Result<Self> {
        config.validate()?;
        let grouping = build_grouping(&config.group_by);
        let mem_usage = size_of::<Self>()
            + grouping.capacity() * size_of::<Grouping>()
            + grouping
                .iter()
                .map(|key| match key {
                    Grouping::Field { path } | Grouping::Tokenized { path, .. } => path.mem_usage(),
                    Grouping::Structure => 0,
                })
                .sum::<usize>();
        Ok(Self {
            grouping,
            root: GroupNode::default(),
            token_buf: Vec::new(),
            mem_usage,
        })
    }

    /// Retains `document` in its cluster group and updates the retained memory estimate.
    ///
    /// `document` must belong to `data`, and every push to this clusterer must share the same
    /// `data` instance.
    pub fn push(&mut self, document: MappedDoc, data: &QuickwitDocData) {
        self.mem_usage += document.bindings_mem_usage();
        let root_object = document.as_object(data);
        let structure_hash = document.structure_hash();
        let leaf = self.root.leaf(
            group_keys(
                &mut self.grouping,
                root_object,
                structure_hash,
                data.dictionary(),
            ),
            &mut self.token_buf,
            &mut self.mem_usage,
        );
        let capacity = leaf.capacity();
        leaf.push(document);
        self.mem_usage += (leaf.capacity() - capacity) * size_of::<MappedDoc>();
    }

    /// Returns leaf group counts in drain order.
    pub fn group_sizes(&self, dict: &ByteDictionary) -> Vec<usize> {
        let mut sizes = Vec::new();
        self.root.collect_group_sizes(dict, &mut sizes);
        sizes
    }

    /// Estimated retained memory across buffered document bindings and grouping structures.
    /// Does not include the shared [`QuickwitDocData`], which is accounted for once by the caller.
    pub fn mem_usage(&self) -> usize {
        self.mem_usage + self.token_buf.capacity()
    }

    /// Consumes the clusterer and visits every document in cluster order.
    pub fn drain<E>(
        self,
        dict: &ByteDictionary,
        visit: &mut impl FnMut(MappedDoc) -> Result<(), E>,
    ) -> Result<(), E> {
        self.root.drain(dict, visit)
    }
}
